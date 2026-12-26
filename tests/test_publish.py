"""publish: a recorded day end to end, validated against the TIDES schemas."""

import csv
import gzip
import hashlib
import io
import json
from datetime import date, timedelta
from importlib.metadata import version
from pathlib import Path

import jsonschema
import obstore
import pytest
from frictionless import Package
from helpers import (
    gtfs_zip,
    local,
    lon_at,
    put_polls,
    put_static,
    tu_message,
    vp_message,
)
from obstore.store import MemoryStore

from gtfs_zone_rt_archive import publish
from gtfs_zone_rt_archive.config import Feed
from gtfs_zone_rt_archive.gtfs import Gtfs
from gtfs_zone_rt_archive.tides import TABLES

D = date(2026, 11, 5)
SCHEMAS = Path(publish.__file__).parent / "schemas"
PROFILE = Path(__file__).parent / "fixtures" / "tides-datapackage-profile.json"
FEED = Feed(
    enabled=True,
    producer="test",
    static="https://example.com/gtfs.zip",
    vehicle_positions="https://example.com/vp.pb",
    trip_updates="https://example.com/tu.pb",
)


def _get(store, key):
    return bytes(obstore.get(store, key).bytes())


def test_a_recorded_day_is_published_and_valid(stores, tmp_path):
    raw_store, tides_store = stores
    entry = publish.build_day(raw_store, tides_store, "f", FEED, D)
    assert entry["trips"] == 1
    assert entry["predictions"] > 0
    assert 0 < entry["coverage"] < 0.05

    prefix = "tides/f/2026-11-05"
    descriptor = json.loads(_get(tides_store, f"{prefix}/datapackage.json"))
    assert descriptor["gtfs_zone"]["counts"]["trips_performed"] == 1
    assert descriptor["gtfs_zone"]["counts"]["schedule_retimed_trips"] == 0
    assert descriptor["gtfs_zone"]["rezoned_stops"] == []
    assert descriptor["gtfs_zone"]["generator"]["name"] == "gtfs-zone-rt-archive"
    gtfs_url = descriptor["gtfs_zone"]["gtfs"]
    assert _get(tides_store, gtfs_url.removeprefix(f"{publish.BASE_URL}/"))
    jsonschema.validate(descriptor, json.loads(PROFILE.read_text()))

    # Validate the tables locally: vendored schemas instead of the pinned URLs.
    for table in TABLES:
        meta = obstore.head(tides_store, f"{prefix}/{table}.csv")
        assert meta["size"] > 0
        schema = f"{table}.schema.json"
        (tmp_path / schema).write_bytes((SCHEMAS / schema).read_bytes())
        (tmp_path / f"{table}.csv").write_bytes(
            gzip.decompress(_get(tides_store, f"{prefix}/{table}.csv"))
        )
    local_descriptor = {
        "name": descriptor["name"],
        "resources": [
            {**r, "schema": f"{r['name']}.schema.json"} for r in descriptor["resources"]
        ],
    }
    for r in local_descriptor["resources"]:
        r.pop("tides-table")
        r.pop("profile")
    report = Package(local_descriptor, basepath=str(tmp_path)).validate()
    assert report.valid, report.flatten(["rowNumber", "fieldName", "type", "note"])

    index = json.loads(_get(tides_store, "index.json"))
    assert index["feeds"]["f"] == {"producer": "test", "dates": {"2026-11-05": entry}}


def test_csv_upload_carries_gzip_encoding(stores):
    raw_store, tides_store = stores
    publish.build_day(raw_store, tides_store, "f", FEED, D)
    result = obstore.get(tides_store, "tides/f/2026-11-05/stop_visits.csv")
    assert result.attributes["Content-Encoding"] == "gzip"
    text = gzip.decompress(bytes(result.bytes())).decode()
    assert text.splitlines()[0].startswith("service_date,trip_id_performed,")


def test_a_day_without_recording_removes_its_package(stores):
    raw_store, tides_store = stores
    publish.build_day(raw_store, tides_store, "f", FEED, D)
    for batch in obstore.list(raw_store, prefix="raw/f/2026-11-05/"):
        obstore.delete(raw_store, [m["path"] for m in batch])
    assert publish.build_day(raw_store, tides_store, "f", FEED, D) is None
    keys = [m["path"] for b in obstore.list(tides_store, prefix="tides/") for m in b]
    assert keys == []
    index = json.loads(_get(tides_store, "index.json"))
    assert index["feeds"]["f"]["dates"] == {}


def _record_puts(monkeypatch):
    written = []
    put = obstore.put

    def recording_put(store, key, *args, **kwargs):
        written.append(key)
        return put(store, key, *args, **kwargs)

    monkeypatch.setattr(obstore, "put", recording_put)
    return written


def test_root_package_describes_the_index(stores):
    raw_store, tides_store = stores
    publish.build_day(raw_store, tides_store, "f", FEED, D)
    index = _get(tides_store, "index.json")
    # No feed_url, licenses or sources: unknown keys are omitted, never null.
    descriptor = json.loads(_get(tides_store, "datapackage.json"))
    assert next(iter(descriptor)) == "$schema"
    assert descriptor == {
        "$schema": "https://datapackage.org/profiles/2.0/datapackage.json",
        "name": "rt-archive",
        "id": "https://gtfs.zone/data/rt-archive/",
        "title": "Recorded realtime",
        "homepage": "https://gtfs.zone/data/rt-archive/",
        "created": json.loads(index)["generated"],
        "resources": [
            {
                "name": "index",
                "path": "index.json",
                "format": "json",
                "mediatype": "application/json",
                "bytes": len(index),
                "hash": f"sha256:{hashlib.sha256(index).hexdigest()}",
            }
        ],
        "gtfs_zone": {
            "index": "https://rt-archive.gtfs.zone/index.json",
            "documentation": (
                "https://github.com/gtfs-zone/gtfs-zone-rt-archive"
                "/blob/main/README.md#published-files"
            ),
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
    attributes = obstore.get(tides_store, "datapackage.json").attributes
    assert attributes["Content-Type"] == "application/json"
    assert attributes["Cache-Control"] == publish.INDEX_CACHE


def test_the_documentation_link_names_a_readme_heading():
    anchor = publish.DOCUMENTATION.partition("#")[2]
    readme = (Path(__file__).parent.parent / "README.md").read_text()
    headings = [h[3:] for h in readme.splitlines() if h.startswith("## ")]
    assert anchor in [h.lower().replace(" ", "-") for h in headings]


def test_root_package_is_written_last(stores, monkeypatch):
    raw_store, tides_store = stores
    written = _record_puts(monkeypatch)
    publish.build_day(raw_store, tides_store, "f", FEED, D)
    assert written[-2:] == ["index.json", "datapackage.json"]
    assert written.count("datapackage.json") == 1

    # Removing a package publishes too.
    for batch in obstore.list(raw_store, prefix="raw/f/2026-11-05/"):
        obstore.delete(raw_store, [m["path"] for m in batch])
    written.clear()
    publish.build_day(raw_store, tides_store, "f", FEED, D)
    assert written == ["index.json", "datapackage.json"]


def test_a_failed_root_package_write_fails_the_build_and_keeps_the_package(
    stores, monkeypatch
):
    raw_store, tides_store = stores
    put = publish.put

    def failing_put(store, key, data, **attributes):
        if key == "datapackage.json":
            raise OSError("put failed")
        put(store, key, data, **attributes)

    monkeypatch.setattr(publish, "put", failing_put)
    with pytest.raises(OSError, match="put failed"):
        publish.build_day(raw_store, tides_store, "f", FEED, D)
    index = json.loads(_get(tides_store, "index.json"))
    assert list(index["feeds"]["f"]["dates"]) == ["2026-11-05"]
    assert _get(tides_store, "tides/f/2026-11-05/datapackage.json")


def test_index_carries_the_configured_feed_id(stores):
    raw_store, tides_store = stores
    with_id = FEED.model_copy(update={"feed_id": "f-8c5d5cc66b"})
    entry = publish.build_day(raw_store, tides_store, "f", FEED, D)
    assert "feedId" not in json.loads(_get(tides_store, "index.json"))["feeds"]["f"]

    publish.build_day(raw_store, tides_store, "f", with_id, D)
    index = json.loads(_get(tides_store, "index.json"))
    assert index["feeds"]["f"] == {
        "producer": "test",
        "feedId": "f-8c5d5cc66b",
        "dates": {"2026-11-05": entry},
    }


def test_trips_before_midnight_when_the_clocks_go_forward_are_built():
    # 00:05:00 on 2027-03-14 is 23:05 the evening before.
    raw_store, tides_store = MemoryStore(), MemoryStore()
    times = [("00:05:00", "A", 1), ("00:15:00", "B", 2), ("00:25:00", "C", 3)]
    data = gtfs_zip([("T1", t, t, stop, seq) for t, stop, seq in times])
    a = local("2027-03-13", "23:05:00")
    put_static(raw_store, "f", data, a - 3600)
    line = Gtfs(data).trips["T1"].line
    polls = []
    for c in range(a - 60, a + 1260, 15):
        m = max(0.0, (c - a) / 600 * line.dists[1])
        vp = vp_message(c, [("bus1", "T1", "20270314", lon_at(m), c)])
        polls.append((c, vp, tu_message(c, [("T1", "20270314", [(2, 0)])])))
    put_polls(raw_store, "f", polls)
    publish.build_day(raw_store, tides_store, "f", FEED, date(2027, 3, 14))
    text = gzip.decompress(_get(tides_store, "tides/f/2027-03-14/stop_visits.csv"))
    visits = list(csv.DictReader(io.StringIO(text.decode())))
    assert [r["schedule_departure_time"] for r in visits] == [
        publish.iso(a + s) for s in (0, 600, 1200)
    ]
    assert all(r["actual_departure_time"] for r in visits)


def test_untagged_fixes_after_midnight_when_the_clocks_go_back_are_kept():
    raw_store, tides_store = MemoryStore(), MemoryStore()
    c = local("2026-11-01", "00:30:00")
    put_static(raw_store, "f", gtfs_zip(), c - 3600)
    put_polls(
        raw_store,
        "f",
        [(c, vp_message(c, [("bus1", None, None, lon_at(0), c)]), tu_message(c, []))],
    )
    publish.build_day(raw_store, tides_store, "f", FEED, date(2026, 11, 1))
    key = "tides/f/2026-11-01/vehicle_locations.csv"
    text = gzip.decompress(_get(tides_store, key)).decode()
    [ping] = csv.DictReader(io.StringIO(text))
    assert ping["event_timestamp"] == publish.iso(c)


@pytest.mark.parametrize(("day", "hours"), [("2026-11-01", 25), ("2027-03-14", 23)])
def test_coverage_is_of_the_calendar_day_on_clock_changes(day, hours):
    raw_store, tides_store = MemoryStore(), MemoryStore()
    a = local(day, "00:00:00")
    put_static(raw_store, "f", gtfs_zip(), a - 3600)
    end = a + hours * 3600
    assert end == local(date.fromisoformat(day) + timedelta(days=1), "00:00:00")
    polls = [(c, vp_message(c, []), tu_message(c, [])) for c in range(a, end + 1, 60)]
    put_polls(raw_store, "f", polls)
    entry = publish.build_day(
        raw_store, tides_store, "f", FEED, date.fromisoformat(day)
    )
    assert entry["coverage"] == 1.0
