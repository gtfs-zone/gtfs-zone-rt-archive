"""replay: variants over a published day, and what the index says about them."""

import csv
import gzip
import hashlib
import io
import json
import threading
from datetime import date, timedelta
from pathlib import Path

import jsonschema
import obstore
import pytest
from gtfs_zone_rt_delay_estimator.predictors.base import Need
from gtfs_zone_rt_delay_estimator.replay import PREDICTION_COLUMNS
from gtfs_zone_rt_delay_estimator.variants import Variant
from obstore.store import MemoryStore

from gtfs_zone_rt_archive import publish, replay
from gtfs_zone_rt_archive.config import Feed
from gtfs_zone_rt_archive.tides import columns

D = date(2026, 11, 5)
PROFILE = Path(__file__).parent / "fixtures" / "datapackage-2.0-profile.json"
PREFIX = "tides/f/2026-11-05"
FEED = Feed(
    enabled=True,
    producer="test",
    static="https://example.com/gtfs.zip",
    vehicle_positions="https://example.com/vp.pb",
    trip_updates="https://example.com/tu.pb",
)
GPS = Variant.build("gps")
SCHEDULE = Variant.build("schedule")


def _get(store, key):
    return bytes(obstore.get(store, key).bytes())


def _day(store, d=D):
    return publish.read_index(store)["feeds"]["f"]["dates"].get(d.isoformat())


def _assert_described(store):
    """The root package is valid and matches the files as they are in the bucket."""
    descriptor = json.loads(_get(store, "datapackage.json"))
    jsonschema.validate(descriptor, json.loads(PROFILE.read_text()))
    resources = descriptor["resources"]
    assert [r["path"] for r in resources] == ["index.json", "methods.json"]
    for resource in resources:
        data = _get(store, resource["path"])
        assert resource["bytes"] == len(data)
        assert resource["hash"] == f"sha256:{hashlib.sha256(data).hexdigest()}"
    assert descriptor["created"] == publish.read_index(store)["generated"]


def _build(stores):
    return publish.build_day(*stores, "f", FEED, D)


def _replay(store, variant=GPS):
    return replay.replay_day(store, "f", D, variant, FEED.build_lag_days)


@pytest.fixture
def tides(stores):
    _build(stores)
    return stores[1]


def test_columns_are_those_of_the_recorded_predictions():
    assert list(PREDICTION_COLUMNS) == columns("stop_time_predictions")


def test_a_variant_is_published_and_listed(tides):
    before = _day(tides)
    entry = _replay(tides)
    result = obstore.get(tides, f"{PREFIX}/predictions/gps.csv")
    data = bytes(result.bytes())
    recorded = obstore.get(tides, f"{PREFIX}/stop_time_predictions.csv")
    assert result.attributes == recorded.attributes

    rows = list(csv.DictReader(io.StringIO(gzip.decompress(data).decode())))
    assert {r["producer"] for r in rows} == {"gtfs.zone/gps"}
    assert entry == {
        "version": GPS.meta.version,
        "params_hash": GPS.params_hash,
        "rows": len(rows),
        "bytes": len(data),
    }
    assert rows
    assert _day(tides) == {**before, "variants": {"gps": entry}}


def test_only_published_vehicle_ids_are_written(tides):
    _replay(tides)
    text = gzip.decompress(_get(tides, f"{PREFIX}/predictions/gps.csv")).decode()
    rows = list(csv.DictReader(io.StringIO(text)))
    assert {r["vehicle_id"] for r in rows} <= {"bus1", ""}
    assert list(rows[0]) == columns("stop_time_predictions")


def test_a_day_without_a_package_is_skipped(tides):
    before = publish.read_index(tides)
    lag = FEED.build_lag_days
    day = D + timedelta(days=1)
    assert replay.replay_day(tides, "f", day, GPS, lag) is None
    assert publish.read_index(tides) == before


def test_rebuilding_a_day_unlists_its_variants_until_replayed(stores):
    entry = _build(stores)
    _replay(stores[1])
    _replay(stores[1], SCHEDULE)
    _build(stores)
    assert _day(stores[1]) == entry
    _replay(stores[1])
    assert list(_day(stores[1])["variants"]) == ["gps"]


def test_a_build_that_dies_while_uploading_leaves_no_variant_listed(
    stores, monkeypatch
):
    _build(stores)
    _replay(stores[1])
    monkeypatch.setattr(publish, "csv_bytes", lambda *a: 1 / 0)
    with pytest.raises(ZeroDivisionError):
        _build(stores)
    assert "variants" not in _day(stores[1])


def test_removing_a_day_removes_its_variants(stores):
    _build(stores)
    _replay(stores[1])
    for batch in obstore.list(stores[0], prefix="raw/f/2026-11-05/"):
        obstore.delete(stores[0], [m["path"] for m in batch])
    assert _build(stores) is None
    keys = [m["path"] for b in obstore.list(stores[1], prefix="tides/") for m in b]
    assert keys == []
    assert _day(stores[1]) is None


def test_a_failed_upload_unlists_the_variant_only(tides, monkeypatch):
    _replay(tides)
    schedule = _replay(tides, SCHEDULE)
    monkeypatch.setattr(replay, "put", lambda *a, **k: 1 / 0)
    with pytest.raises(ZeroDivisionError):
        _replay(tides)
    assert _day(tides)["variants"] == {"schedule": schedule}


def test_a_failed_replay_keeps_what_was_published(tides, monkeypatch):
    entry = _replay(tides)
    monkeypatch.setattr(replay, "replay", lambda *a: 1 / 0)
    with pytest.raises(ZeroDivisionError):
        _replay(tides)
    assert _day(tides)["variants"] == {"gps": entry}


@pytest.mark.parametrize("step", ["replay", "put"])
def test_a_variant_of_a_package_rebuilt_meanwhile_is_not_listed(
    tides, monkeypatch, step
):
    _replay(tides)
    original = getattr(replay, step)

    def rebuild_first(*args, **kwargs):
        table = publish.csv_bytes("stop_visits", [])
        obstore.put(tides, f"{PREFIX}/stop_visits.csv", gzip.compress(table))
        entry = {"trips": 1, "predictions": 1, "coverage": 1.0}
        publish.update_index(tides, "f", FEED, D, entry)
        return original(*args, **kwargs)

    monkeypatch.setattr(replay, step, rebuild_first)
    with pytest.raises(replay.PackageChangedError):
        _replay(tides)
    assert "variants" not in _day(tides)


def test_a_rebuild_between_the_check_and_the_write_is_noticed(tides, monkeypatch):
    original = replay._input_tags
    calls = []

    def rebuilt_right_after(*args):
        tags = original(*args)
        calls.append(tags)
        if len(calls) == 2:
            table = publish.csv_bytes("stop_visits", [])
            obstore.put(tides, f"{PREFIX}/stop_visits.csv", gzip.compress(table))
            entry = {"trips": 1, "predictions": 1, "coverage": 1.0}
            publish.update_index(tides, "f", FEED, D, entry)
        return tags

    monkeypatch.setattr(replay, "_input_tags", rebuilt_right_after)
    with pytest.raises(replay.PackageChangedError):
        _replay(tides)
    assert len(calls) == 3
    assert "variants" not in _day(tides)


def test_concurrent_index_edits_all_survive():
    store = MemoryStore()
    days = [D + timedelta(days=i) for i in range(2)]
    for d in days:
        publish.update_index(store, "f", FEED, d, {"trips": 1})
    start = threading.Barrier(12)
    errors = []

    def add(d, n):
        def edit(index):
            day = index["feeds"]["f"]["dates"][d.isoformat()]
            day.setdefault("variants", {})[f"v{n}"] = {"rows": n}
            return True

        try:
            start.wait()
            publish.edit_index(store, edit)
        except Exception as e:
            errors.append(e)

    threads = [
        threading.Thread(target=add, args=(d, n)) for d in days for n in range(6)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []
    for d in days:
        assert set(_day(store, d)["variants"]) == {f"v{n}" for n in range(6)}


def test_the_root_package_follows_every_replay_step(tides):
    replay.publish_manifest(tides, [GPS])
    _assert_described(tides)
    _replay(tides)
    _assert_described(tides)
    publish.unlist_variants(tides, "f", D, "gps")
    _assert_described(tides)
    replay.publish_manifest(tides, [GPS, SCHEDULE])
    _assert_described(tides)


def test_a_root_package_write_overtaken_by_another_edit_is_repeated(tides, monkeypatch):
    replay.publish_manifest(tides, [GPS])
    original = publish.put
    once = []

    def overtaken(store, key, data, **attributes):
        if key == "datapackage.json" and not once:
            once.append(True)
            publish.update_index(tides, "g", FEED, D, {"trips": 2})
        original(store, key, data, **attributes)

    monkeypatch.setattr(publish, "put", overtaken)
    publish.update_index(tides, "f", FEED, D, {"trips": 1})
    assert list(publish.read_index(tides)["feeds"]) == ["f", "g"]
    _assert_described(tides)


def test_the_manifest_alone_is_not_described():
    store = MemoryStore()
    replay.publish_manifest(store, [GPS])
    with pytest.raises(FileNotFoundError):
        _get(store, "datapackage.json")


def test_two_first_writers_of_the_index_both_land():
    store = MemoryStore()
    once = []

    def edit(index):
        if not once:
            once.append(True)
            publish.update_index(store, "g", FEED, D, {"trips": 2})
        index["feeds"]["f"] = {"producer": "test", "dates": {}}
        return True

    publish.edit_index(store, edit)
    assert list(publish.read_index(store)["feeds"]) == ["f", "g"]


def test_an_edit_that_changes_nothing_writes_nothing(tides):
    tag = obstore.head(tides, publish.INDEX)["e_tag"]
    publish.unlist_variants(tides, "f", D)
    publish.unlist_variants(tides, "nowhere", D, "gps")
    assert obstore.head(tides, publish.INDEX)["e_tag"] == tag


def test_the_manifest_is_written_only_when_it_changes(tides):
    replay.publish_manifest(tides, [GPS, SCHEDULE])
    manifest = json.loads(_get(tides, "methods.json"))
    assert [v["id"] for v in manifest["variants"]] == ["gps", "schedule"]
    tag = obstore.head(tides, "methods.json")["e_tag"]
    replay.publish_manifest(tides, [SCHEDULE, GPS])
    assert obstore.head(tides, "methods.json")["e_tag"] == tag
    replay.publish_manifest(tides, [GPS])
    assert obstore.head(tides, "methods.json")["e_tag"] != tag


class _WithHistory:
    """A variant that also needs history, whatever its method does with it."""

    def __init__(self, variant):
        self._variant = variant
        self.meta = type("Meta", (), {})()
        self.meta.version = variant.meta.version
        self.meta.needs = variant.meta.needs | {Need.HISTORY}

    def __getattr__(self, name):
        return getattr(self._variant, name)


def test_history_is_the_days_published_before_this_one(tides, monkeypatch):
    for back in range(1, 5):
        d = D - timedelta(days=back)
        for table in ("stop_visits.csv", "datapackage.json"):
            obstore.copy(tides, f"{PREFIX}/{table}", f"tides/f/{d}/{table}")
        publish.update_index(tides, "f", FEED, d, {"trips": 1})
    read = []
    load = replay.load_history

    def spy(visits, day, tz, lag):
        def noted():
            for d, rows in visits:
                read.append(d.isoformat())
                yield d, rows

        return load(noted(), day, tz, lag)

    monkeypatch.setattr(replay, "load_history", spy)
    monkeypatch.setattr(replay, "DEFAULT_HISTORY_DAYS", 2)
    replay.replay_day(tides, "f", D, GPS, 1)
    assert read == []
    replay.replay_day(tides, "f", D, _WithHistory(GPS), 2)
    assert read == ["2026-11-01", "2026-11-02"]
