"""Replays prediction variants over a published service day.

A variant is a method of gtfs-zone-rt-delay-estimator at given params, listed in
gtfs-zone-infra's methods.yaml. Its predictions go to
tides/<feed>/<date>/predictions/<variant>.csv, in the columns, compression and
headers of stop_time_predictions.csv, and the day's index.json entry gets

    "variants": {"<id>": {"version", "params_hash", "rows", "bytes"}}

bytes is the gzipped size, as stored and as transferred. A variant that is
missing there has no predictions for the day's current package, whatever file may
still be stored. methods.json at the root describes every variant.

Everything is read back from the public bucket, so a replay knows no more than a
reader of the archive does.
"""

from __future__ import annotations

import csv
import gzip
import io
import json
import logging
import time
from typing import TYPE_CHECKING, Any

import obstore
from gtfs_zone_rt_delay_estimator.config import DEFAULT_HISTORY_DAYS
from gtfs_zone_rt_delay_estimator.history import history_dates, load_history
from gtfs_zone_rt_delay_estimator.manifest import build_manifest, dump_manifest
from gtfs_zone_rt_delay_estimator.predictors.base import Need
from gtfs_zone_rt_delay_estimator.replay import FeedDay, replay, write_csv
from gtfs_zone_rt_delay_estimator.variants import load_variants

from gtfs_zone_rt_archive import raw
from gtfs_zone_rt_archive.publish import (
    BASE_URL,
    CSV_ATTRIBUTES,
    JSON_ATTRIBUTES,
    MANIFEST,
    edit_index,
    package_prefix,
    publish_root_package,
    put,
    read_index,
    unlist_variants,
)

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator
    from datetime import date
    from pathlib import Path

    from gtfs_zone_rt_delay_estimator.replay import Predictions
    from gtfs_zone_rt_delay_estimator.segments import History
    from gtfs_zone_rt_delay_estimator.variants import Variant, VariantSpec
    from obstore.store import ObjectStore

    from gtfs_zone_rt_archive.config import FeedsFile

log = logging.getLogger(__name__)

# The objects a replay reads. `build_day` uploads the descriptor last.
INPUTS = (
    "trips_performed.csv",
    "stop_visits.csv",
    "vehicle_locations.csv",
    "datapackage.json",
)


class PackageChangedError(Exception):
    """The day was rebuilt or removed while a variant was replaying it."""


def load_methods(path: Path | None, feeds: FeedsFile) -> list[VariantSpec]:
    """The variants methods.yaml lists; none without a file.

    Raises for a method or param the installed estimator does not know, and for
    a feed that is not in feeds.yaml.
    """
    specs = load_variants(path) if path else []
    for spec in specs:
        unknown = sorted(set(spec.feeds or ()) - set(feeds.feeds))
        if unknown:
            raise ValueError(f"{path}: {spec.id}: unknown feeds: {', '.join(unknown)}")
    return specs


def publish_manifest(store: ObjectStore, variants: Iterable[Variant]) -> None:
    data = dump_manifest(build_manifest(variants)).encode()
    if raw.get_bytes(store, MANIFEST) != data:
        put(store, MANIFEST, data, **JSON_ATTRIBUTES)
        publish_root_package(store)


def replay_day(
    store: ObjectStore, name: str, d: date, variant: Variant, build_lag_days: int
) -> dict[str, Any] | None:
    """Replay feed `name`'s service day `d` through `variant` and publish it.

    Returns the variant's index.json entry, or None when the day has no package.
    """
    if d.isoformat() not in _dates(store, name):
        log.info("%s %s: no package to replay", name, d)
        return None
    t0 = time.monotonic()
    prefix = package_prefix(name, d)
    inputs = _input_tags(store, name, d)
    day = _feed_day(store, prefix)
    history = None
    if Need.HISTORY in variant.meta.needs:
        history = _history(store, name, d, day, build_lag_days)
    [predictions] = replay(day, [variant], history)
    data = _gzipped_csv(predictions)
    entry = {
        "version": variant.meta.version,
        "params_hash": variant.params_hash,
        "rows": len(predictions),
        "bytes": len(data),
    }
    # Off the index while the file is replaced, so that what the index says
    # about a file is true whenever this stops.
    unlist_variants(store, name, d, variant.id)
    put(store, f"{prefix}/predictions/{variant.id}.csv", data, **CSV_ATTRIBUTES)
    try:
        _list_variant(store, name, d, variant.id, entry, inputs)
    except PackageChangedError:
        # A replay of the newer package may have listed the file just replaced.
        unlist_variants(store, name, d, variant.id)
        raise
    log.info(
        "%s %s: %s replayed in %.0fs: %s",
        name,
        d,
        variant.id,
        time.monotonic() - t0,
        entry,
    )
    return entry


def _dates(store: ObjectStore, name: str) -> dict[str, Any]:
    return read_index(store)["feeds"].get(name, {}).get("dates", {})


def _input_tags(store: ObjectStore, name: str, d: date) -> list[str | None]:
    prefix = package_prefix(name, d)
    try:
        return [obstore.head(store, f"{prefix}/{key}")["e_tag"] for key in INPUTS]
    except FileNotFoundError as e:
        raise PackageChangedError(f"{prefix} is incomplete") from e


def _list_variant(
    store: ObjectStore,
    name: str,
    d: date,
    variant_id: str,
    entry: dict[str, Any],
    inputs: list[str | None],
) -> None:
    """List a variant, unless its day is no longer the package it was replayed from.

    The check belongs inside the edit: a build ends by writing the index, so one
    that finishes after the check makes the conditional write fail and the check
    run again.
    """

    def edit(index: dict[str, Any]) -> bool:
        day = index["feeds"].get(name, {}).get("dates", {}).get(d.isoformat())
        if day is None or _input_tags(store, name, d) != inputs:
            raise PackageChangedError(f"{name} {d} changed during the replay")
        variants = {**day.get("variants", {}), variant_id: entry}
        day["variants"] = dict(sorted(variants.items()))
        return True

    edit_index(store, edit)


def _get(store: ObjectStore, key: str) -> bytes:
    return bytes(obstore.get(store, key).bytes())


def _rows(store: ObjectStore, key: str) -> Iterator[dict[str, str]]:
    with gzip.open(
        io.BytesIO(_get(store, key)), "rt", encoding="utf-8", newline=""
    ) as f:
        yield from csv.DictReader(f)


def _feed_day(store: ObjectStore, prefix: str) -> FeedDay:
    descriptor = json.loads(_get(store, f"{prefix}/datapackage.json"))
    gtfs = descriptor["gtfs_zone"]["gtfs"].removeprefix(f"{BASE_URL}/")
    return FeedDay.from_rows(
        _rows(store, f"{prefix}/trips_performed.csv"),
        _rows(store, f"{prefix}/stop_visits.csv"),
        _rows(store, f"{prefix}/vehicle_locations.csv"),
        io.BytesIO(_get(store, gtfs)),
    )


def _history(
    store: ObjectStore, name: str, d: date, day: FeedDay, build_lag_days: int
) -> History:
    # The days the live worker learns from by default, so both see the same history.
    window = history_dates(d, DEFAULT_HISTORY_DAYS, build_lag_days)
    published = _dates(store, name)
    dates = [k for k in window if k.isoformat() in published]
    log.info("%s %s: history from %d days up to %s", name, d, len(dates), window[-1])
    return load_history(
        (
            (k, _rows(store, f"{package_prefix(name, k)}/stop_visits.csv"))
            for k in dates
        ),
        d,
        day.tz,
        build_lag_days,
    )


def _gzipped_csv(predictions: Predictions) -> bytes:
    out = io.BytesIO()
    with (
        gzip.GzipFile(fileobj=out, mode="wb", mtime=0) as z,
        io.TextIOWrapper(z, encoding="utf-8", newline="") as f,
    ):
        write_csv(predictions, f)
    return out.getvalue()
