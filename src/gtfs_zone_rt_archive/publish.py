"""Builds one feed's service day and publishes it to the TIDES bucket.

Layout: tides/<feed>/<date>/{datapackage.json, <table>.csv} with the CSVs
stored gzipped (Content-Encoding: gzip), gtfs/<feed>/<sha8>.zip for the
snapshot a package was built against, index.json listing every package, and
a root datapackage.json describing the bucket for https://gtfs.zone/data/.
`replay.py` adds tides/<feed>/<date>/predictions/<variant>.csv and methods.json.
"""

from __future__ import annotations

import csv
import gzip
import hashlib
import io
import json
import logging
import random
import time
from datetime import date, timedelta
from importlib.metadata import version
from typing import TYPE_CHECKING, Any
from zoneinfo import ZoneInfo

import obstore
from obstore.exceptions import AlreadyExistsError, PreconditionError

from gtfs_zone_rt_archive import raw
from gtfs_zone_rt_archive.gtfs import Gtfs, local_midnight, local_noon, pick_static
from gtfs_zone_rt_archive.tides import TABLES, DayBuilder, columns, iso

if TYPE_CHECKING:
    from collections.abc import Callable

    from obstore.store import ObjectStore

    from gtfs_zone_rt_archive.config import Feed

log = logging.getLogger(__name__)

VERSION = version("gtfs-zone-rt-archive")
BASE_URL = "https://rt-archive.gtfs.zone"
# The gtfs-zone/predictions commit the vendored schemas were copied from.
TIDES_REF = "867222a07c9d570c0f0e05eea42caea066e1b366"
TIDES_SPEC = f"https://raw.githubusercontent.com/gtfs-zone/TIDES/{TIDES_REF}/spec"
INDEX = "index.json"
MANIFEST = "methods.json"
# At the root of the bucket; each day's own is under its package_prefix().
ROOT_PACKAGE = "datapackage.json"
DATA_PACKAGE_PROFILE = "https://datapackage.org/profiles/2.0/datapackage.json"
DATASET_PAGE = "https://gtfs.zone/data/rt-archive/"
DOCUMENTATION = (
    "https://github.com/gtfs-zone/gtfs-zone-rt-archive/blob/main/README.md"
    "#published-files"
)
PACKAGE_CACHE = "public, max-age=86400"
INDEX_CACHE = "public, max-age=600"
CSV_ATTRIBUTES = {
    "Content-Type": "text/csv; charset=utf-8",
    "Content-Encoding": "gzip",
    "Cache-Control": PACKAGE_CACHE,
}
JSON_ATTRIBUTES = {"Content-Type": "application/json", "Cache-Control": INDEX_CACHE}
INDEX_TRIES = 20


def package_prefix(feed: str, d: date) -> str:
    return f"tides/{feed}/{d.isoformat()}"


def csv_bytes(table: str, rows: list[dict[str, Any]]) -> bytes:
    out = io.StringIO()
    w = csv.DictWriter(out, columns(table), extrasaction="raise", lineterminator="\n")
    w.writeheader()
    for row in rows:
        w.writerow(
            {
                k: ("true" if v else "false") if isinstance(v, bool) else v
                for k, v in row.items()
            }
        )
    return out.getvalue().encode()


def put(store: ObjectStore, key: str, data: bytes, **attributes: str) -> None:
    obstore.put(store, key, data, use_multipart=False, attributes=attributes)


def load_gtfs(store: ObjectStore, feed: str, d: date) -> tuple[str, Gtfs] | None:
    """The snapshot live at local noon of `d`, as (sha8, Gtfs)."""
    log_bytes = raw.static_log(store, feed)
    # The zone comes from the snapshot itself: guess with UTC noon, then redo.
    sha8 = pick_static(log_bytes, local_noon(d, ZoneInfo("UTC")))
    gtfs = None
    for _ in range(2):
        if sha8 is None:
            return None
        data = raw.static_zip(store, feed, sha8)
        if data is None:
            log.warning("%s: static log names missing gtfs-%s.zip", feed, sha8)
            return None
        gtfs = Gtfs(data, d)
        local = pick_static(log_bytes, local_noon(d, gtfs.tz))
        if local == sha8:
            break
        sha8 = local
    assert gtfs is not None and sha8 is not None
    return sha8, gtfs


def build_day(
    raw_store: ObjectStore,
    tides_store: ObjectStore,
    name: str,
    feed: Feed,
    d: date,
) -> dict[str, Any] | None:
    """Build and publish feed `name`'s service day `d`.

    Returns the index.json entry, or None when nothing was recorded (any
    earlier package for the day is then removed).
    """
    loaded = load_gtfs(raw_store, name, d)
    if loaded is None:
        log.info("%s %s: no static GTFS", name, d)
        _unpublish(tides_store, name, feed, d)
        return None
    sha8, gtfs = loaded
    midnight = local_midnight(d, gtfs.tz)
    # When the clocks go forward the first trips run before local midnight. When
    # they go back, untagged fixes from local midnight on are still the day's.
    start = min(midnight, gtfs.service_day_start(d))
    end = local_midnight(d + timedelta(days=feed.build_lag_days + 1), gtfs.tz)
    rec = raw.Recording(raw_store, name, start, end)
    until = feed.vp_eastern_wall_clock_until
    builder = DayBuilder(
        gtfs, d, feed.producer, until.timestamp() if until is not None else None
    )
    t0 = time.monotonic()
    for poll in rec.polls():
        builder.add(poll)
    if rec.coverage and rec.coverage[-1][1] < end - raw.MAX_GAP:
        builder.withdraw_all(rec.coverage[-1][1])
    if not rec.coverage:
        log.info("%s %s: no recording", name, d)
        _unpublish(tides_store, name, feed, d)
        return None
    package = builder.finish()
    log.info(
        "%s %s: built in %.0fs: %s", name, d, time.monotonic() - t0, package.counts
    )

    gtfs_key = f"gtfs/{name}/{sha8}.zip"
    if raw.get_bytes(tides_store, gtfs_key) is None:
        data = raw.static_zip(raw_store, name, sha8)
        assert data is not None
        put(
            tides_store,
            gtfs_key,
            data,
            **{"Content-Type": "application/zip", "Cache-Control": PACKAGE_CACHE},
        )

    # Before the first upload, so that a build that dies halfway leaves no
    # variant listed next to tables it was not replayed from.
    unlist_variants(tides_store, name, d)
    prefix = package_prefix(name, d)
    for table in TABLES:
        put(
            tides_store,
            f"{prefix}/{table}.csv",
            gzip.compress(csv_bytes(table, package.tables[table]), mtime=0),
            **CSV_ATTRIBUTES,
        )
    coverage = [{"start": iso(a), "end": iso(b)} for a, b in rec.coverage]
    descriptor = datapackage(
        name, d, gtfs.agency, coverage, gtfs_key, package.counts, rezoned_stops(gtfs)
    )
    put(
        tides_store,
        f"{prefix}/datapackage.json",
        json.dumps(descriptor, indent=1).encode(),
        **{"Content-Type": "application/json", "Cache-Control": PACKAGE_CACHE},
    )
    day = (midnight, local_midnight(d + timedelta(days=1), gtfs.tz))
    covered = sum(max(0.0, min(b, day[1]) - max(a, day[0])) for a, b in rec.coverage)
    entry = {
        "trips": package.counts["trips_performed"],
        "predictions": package.counts["stop_time_predictions"],
        "coverage": round(covered / (day[1] - day[0]), 3),
    }
    update_index(tides_store, name, feed, d, entry)
    return entry


def rezoned_stops(gtfs: Gtfs) -> list[dict[str, str]]:
    """Stops retimed because their stop_timezone disagrees with their location."""
    return [
        {"stop_id": z.stop_id, "stop_timezone": z.declared, "location_timezone": z.true}
        for z in gtfs.rezoned
    ]


def datapackage(
    name: str,
    d: date,
    agency: str | None,
    coverage: list[dict[str, str | None]],
    gtfs_key: str,
    counts: dict[str, int],
    rezoned: list[dict[str, str]],
) -> dict[str, Any]:
    return {
        "profile": f"{TIDES_SPEC}/tides-datapackage-profile.json",
        "name": f"{name}-{d.isoformat()}",
        "title": f"{agency or name} realtime, service date {d.isoformat()}",
        "description": (
            "Vehicle locations, GPS-derived stop visits and recorded GTFS-realtime"
            f" stop time predictions for {name}, recorded by gtfs.zone."
        ),
        **({"agency": agency} if agency else {}),
        "resources": [
            {
                "name": table,
                "path": f"{table}.csv",
                "profile": "tabular-data-resource",
                "tides-table": table,
                "schema": f"{TIDES_SPEC}/{table}.schema.json",
                "format": "csv",
                "mediatype": "text/csv",
                "encoding": "utf-8",
            }
            for table in TABLES
        ],
        "gtfs_zone": {
            "coverage": coverage,
            "gtfs": f"{BASE_URL}/{gtfs_key}",
            "counts": counts,
            "rezoned_stops": rezoned,
            "generator": {"name": "gtfs-zone-rt-archive", "version": VERSION},
        },
    }


def read_index(store: ObjectStore) -> dict[str, Any]:
    data = raw.get_bytes(store, INDEX)
    return json.loads(data) if data else {"feeds": {}}


def edit_index(store: ObjectStore, edit: Callable[[dict[str, Any]], bool]) -> None:
    """Apply `edit` to index.json without losing anyone else's edit, then
    describe the result in the root datapackage.json.

    `edit` changes the index in place and returns whether it did. The write is
    conditional on the index still being the one read; otherwise `edit` runs
    again on the newer one, so it must depend on nothing but its argument.
    """
    for attempt in range(INDEX_TRIES):
        try:
            found = obstore.get(store, INDEX)
        except FileNotFoundError:
            index: dict[str, Any] = {"feeds": {}}
            mode: Any = "create"
        else:
            index = json.loads(bytes(found.bytes()))
            mode = {"e_tag": found.meta["e_tag"]}
        if not edit(index):
            return
        index["feeds"] = dict(sorted(index["feeds"].items()))
        index["generated"] = iso(time.time())
        try:
            obstore.put(
                store,
                INDEX,
                json.dumps(index, separators=(",", ":")).encode(),
                mode=mode,
                use_multipart=False,
                attributes=JSON_ATTRIBUTES,
            )
        except (AlreadyExistsError, PreconditionError):
            log.info("%s changed while editing it, try %d", INDEX, attempt + 1)
            time.sleep(random.uniform(0, min(2.0, 0.05 * 2**attempt)))
        else:
            publish_root_package(store)
            return
    raise RuntimeError(f"{INDEX} kept changing, gave up after {INDEX_TRIES} tries")


def update_index(
    store: ObjectStore,
    name: str,
    feed: Feed,
    d: date,
    entry: dict[str, Any] | None,
) -> None:
    """Set (or with None remove) one date of index.json.

    The new entry lists no variants: they were replayed from the package that
    this one replaces.
    """

    def edit(index: dict[str, Any]) -> bool:
        dates = index["feeds"].get(name, {}).get("dates", {})
        if entry is None:
            dates.pop(d.isoformat(), None)
        else:
            dates[d.isoformat()] = dict(entry)
        index["feeds"][name] = {
            "producer": feed.producer,
            **({"feedId": feed.feed_id} if feed.feed_id else {}),
            "dates": dict(sorted(dates.items())),
        }
        return True

    edit_index(store, edit)


def unlist_variants(
    store: ObjectStore, name: str, d: date, variant_id: str | None = None
) -> None:
    """Take one variant, or all, off a date of index.json."""

    def edit(index: dict[str, Any]) -> bool:
        day = index["feeds"].get(name, {}).get("dates", {}).get(d.isoformat(), {})
        variants = day.get("variants", {})
        gone = [v for v in variants if variant_id in (None, v)]
        for v in gone:
            del variants[v]
        if gone and not variants:
            del day["variants"]
        return bool(gone)

    edit_index(store, edit)


def publish_root_package(store: ObjectStore) -> None:
    """Write the root datapackage.json for the index.json and methods.json now in
    the bucket.

    Concurrent writers may finish in any order, so each one reads the files again
    after its write and repeats it if they are no longer what it described.
    """
    described = None
    for _ in range(INDEX_TRIES):
        files = {
            key: data
            for key in (INDEX, MANIFEST)
            if (data := raw.get_bytes(store, key)) is not None
        }
        # Before the first package there is nothing to describe.
        if INDEX not in files or files == described:
            return
        body = json.dumps(root_package(files), indent=1).encode()
        put(store, ROOT_PACKAGE, body, **JSON_ATTRIBUTES)
        described = files
    raise RuntimeError(f"{INDEX} kept changing while describing it in {ROOT_PACKAGE}")


def root_package(files: dict[str, bytes]) -> dict[str, Any]:
    """The whole archive as a Data Package (https://datapackage.org/).

    It carries no feed_url, since package paths use this archive's feed names,
    and no licenses, since each feed keeps its publisher's terms.
    """
    return {
        "$schema": DATA_PACKAGE_PROFILE,
        "name": "rt-archive",
        "id": DATASET_PAGE,
        "title": "Recorded realtime",
        "homepage": DATASET_PAGE,
        "created": json.loads(files[INDEX])["generated"],
        "resources": [
            {
                "name": path.removesuffix(".json"),
                "path": path,
                "format": "json",
                "mediatype": "application/json",
                "bytes": len(data),
                "hash": f"sha256:{hashlib.sha256(data).hexdigest()}",
            }
            for path, data in files.items()
        ],
        "gtfs_zone": {
            "index": f"{BASE_URL}/{INDEX}",
            "documentation": DOCUMENTATION,
            "generators": [
                {
                    "name": name,
                    "version": version(name),
                    "url": f"https://github.com/gtfs-zone/{name}",
                }
                for name in ("gtfs-zone-rt-archive", "gtfs-zone-rt-delay-estimator")
            ],
        },
    }


def _unpublish(store: ObjectStore, name: str, feed: Feed, d: date) -> None:
    index = read_index(store)
    dates = index["feeds"].get(name, {}).get("dates", {})
    if d.isoformat() not in dates:
        return
    prefix = package_prefix(name, d)
    keys = [
        m["path"] for batch in obstore.list(store, prefix=f"{prefix}/") for m in batch
    ]
    if keys:
        obstore.delete(store, keys)
    update_index(store, name, feed, d, None)
