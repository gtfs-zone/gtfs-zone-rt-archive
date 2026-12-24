"""pipeline: partitions from feeds.yaml and the daily schedule."""

import importlib
from datetime import UTC, datetime

import pytest
from dagster import (
    AssetKey,
    DagsterInstance,
    MultiPartitionKey,
    build_schedule_context,
    build_sensor_context,
    materialize,
)

FEEDS = """
feeds:
  amtrak:
    enabled: true
    producer: rt.gtfs.zone
    static: https://example.com/a.zip
    vehicle_positions: https://example.com/vp
    trip_updates: https://example.com/tu
    build_lag_days: 3
  hudsonlink:
    enabled: true
    producer: rt.gtfs.zone
    static: https://example.com/h.zip
    vehicle_positions: https://example.com/vp
    trip_updates: https://example.com/tu
  old:
    enabled: false
    producer: x
    static: https://example.com/o.zip
    vehicle_positions: https://example.com/vp
    trip_updates: https://example.com/tu
"""

METHODS = """
variants:
  - id: schedule
    method: schedule
  - id: gps-far
    method: gps
    params: {depart_dist: 200}
    feeds: [hudsonlink]
"""
PACKAGE = AssetKey(["tides_package"])
SCHEDULE = AssetKey(["predictions", "schedule"])
GPS_FAR = AssetKey(["predictions", "gps-far"])


@pytest.fixture
def load(tmp_path, monkeypatch):
    feeds = tmp_path / "feeds.yaml"
    feeds.write_text(FEEDS)
    monkeypatch.setenv("RT_ARCHIVE_FEEDS", str(feeds))
    monkeypatch.setenv("S3_ENDPOINT", "http://garage:3900")
    for prefix in ("RAW_", "TIDES_"):
        for name in ("S3_BUCKET", "S3_ACCESS_KEY", "S3_SECRET_KEY"):
            monkeypatch.setenv(f"{prefix}{name}", "x")
    from gtfs_zone_rt_archive.pipeline import definitions

    def load(methods=None):
        if methods is None:
            monkeypatch.delenv("RT_ARCHIVE_METHODS", raising=False)
        else:
            (tmp_path / "methods.yaml").write_text(methods)
            monkeypatch.setenv("RT_ARCHIVE_METHODS", str(tmp_path / "methods.yaml"))
        return importlib.reload(definitions)

    return load


@pytest.fixture
def defs(load):
    return load(METHODS)


def test_partitions_include_disabled_feeds(defs):
    feeds = defs.partitions.get_partitions_def_for_dimension("feed")
    assert feeds.get_partition_keys() == ["amtrak", "hudsonlink", "old"]


def test_schedule_builds_each_enabled_feed_after_its_lag(defs):
    ctx = build_schedule_context(
        scheduled_execution_time=datetime(2026, 11, 10, 16, tzinfo=UTC)
    )
    requests = defs.daily_tides(ctx)
    assert [(r.run_key, r.partition_key) for r in requests] == [
        (
            "amtrak-2026-11-07",
            MultiPartitionKey({"feed": "amtrak", "date": "2026-11-07"}),
        ),
        (
            "hudsonlink-2026-11-09",
            MultiPartitionKey({"feed": "hudsonlink", "date": "2026-11-09"}),
        ),
    ]


def test_definitions_load(defs):
    defs.defs.resolve_all_job_defs()
    assert defs.defs.resolve_job_def("tides").partitions_def == defs.partitions


def test_each_variant_is_an_asset_after_the_package(defs):
    graph = defs.defs.resolve_asset_graph()
    assert graph.get_all_asset_keys() == {PACKAGE, SCHEDULE, GPS_FAR}
    for key in (SCHEDULE, GPS_FAR):
        assert graph.get(key).parent_keys == {PACKAGE}
        assert graph.get(key).partitions_def == defs.partitions


def test_one_step_runs_at_a_time(defs):
    # The implicit job runs what the UI and backfills launch.
    for job in ("tides", "replay", "__ASSET_JOB"):
        executor = defs.defs.resolve_job_def(job).executor_def
        assert executor.name == "multiprocess"
        config = executor.apply_config_mapping({"config": {}}).value
        assert config["config"]["max_concurrent"] == 1


def test_no_methods_file_replays_nothing(load):
    defs = load()
    assert defs.defs.resolve_asset_graph().get_all_asset_keys() == {PACKAGE}
    assert not list(defs.defs.sensors or [])


def test_a_variant_for_an_unknown_feed_is_refused(load):
    with pytest.raises(ValueError, match=r"gps-far: unknown feeds: hudsonlin$"):
        load(METHODS.replace("[hudsonlink]", "[hudsonlin]"))


def test_the_schedule_replays_the_variants_of_each_feed(defs):
    ctx = build_schedule_context(
        scheduled_execution_time=datetime(2026, 11, 10, 16, tzinfo=UTC)
    )
    amtrak, hudsonlink = defs.daily_tides(ctx)
    assert amtrak.asset_selection == [PACKAGE, SCHEDULE]
    assert hudsonlink.asset_selection == [PACKAGE, SCHEDULE, GPS_FAR]


def test_a_failing_variant_blocks_neither_the_package_nor_the_others(defs, monkeypatch):
    replayed = []

    def replay_day(store, name, d, variant, lag):
        if variant.id == "gps-far":
            raise RuntimeError("no")
        replayed.append((name, variant.id, lag))
        return {"rows": 1}

    monkeypatch.setattr(defs, "build_day", lambda *a: None)
    monkeypatch.setattr(defs, "push_success", lambda gatus: None)
    monkeypatch.setattr(defs, "publish_manifest", lambda *a: None)
    monkeypatch.setattr(defs, "replay_day", replay_day)
    result = materialize(
        [defs.tides_package, *defs.variant_assets],
        partition_key=defs.partition_key("hudsonlink", "2026-11-09"),
        instance=DagsterInstance.ephemeral(),
        raise_on_error=False,
    )
    assert not result.success
    assert replayed == [("hudsonlink", "schedule", 1)]
    done = {e.asset_key for e in result.get_asset_materialization_events()}
    assert done == {PACKAGE, SCHEDULE}


def test_a_variant_not_meant_for_a_feed_is_unlisted_there(defs, monkeypatch):
    unlisted = []
    monkeypatch.setattr(
        defs, "unlist_variants", lambda store, *a: unlisted.append((a[0], a[2]))
    )
    monkeypatch.setattr(defs, "replay_day", lambda *a: 1 / 0)
    materialize(
        [a for a in defs.variant_assets if a.key == GPS_FAR],
        partition_key=defs.partition_key("amtrak", "2026-11-09"),
        instance=DagsterInstance.ephemeral(),
    )
    assert unlisted == [("amtrak", "gps-far")]


def test_the_sensor_replays_what_a_rebuild_left_out(defs, monkeypatch):
    monkeypatch.setattr(defs, "build_day", lambda *a: None)
    monkeypatch.setattr(defs, "push_success", lambda gatus: None)
    monkeypatch.setattr(defs, "publish_manifest", lambda *a: None)
    monkeypatch.setattr(defs, "replay_day", lambda *a: None)
    instance = DagsterInstance.ephemeral()
    job = defs.defs.resolve_implicit_global_asset_job_def()
    sensor = defs.defs.resolve_sensor_def("replay_rebuilt")

    def build(day, *selection):
        key = defs.partition_key("hudsonlink", day)
        job.execute_in_process(
            partition_key=key, instance=instance, asset_selection=list(selection)
        )

    def tick(cursor):
        ctx = build_sensor_context(
            instance=instance, cursor=cursor, definitions=defs.defs
        )
        result = sensor.evaluate_tick(ctx)
        return result.cursor, [
            (r.partition_key, r.asset_selection) for r in result.run_requests
        ]

    build("2026-11-07", PACKAGE)
    cursor, requests = tick(None)
    assert requests == []

    build("2026-11-08", PACKAGE)
    build("2026-11-09", PACKAGE, SCHEDULE)
    build("2026-11-10", PACKAGE, SCHEDULE, GPS_FAR)
    cursor, requests = tick(cursor)
    assert requests == [
        (defs.partition_key("hudsonlink", "2026-11-08"), [SCHEDULE, GPS_FAR]),
        (defs.partition_key("hudsonlink", "2026-11-09"), [GPS_FAR]),
    ]
    assert tick(cursor) == (cursor, [])


def test_heartbeat_waits_for_every_scheduled_feed(defs, monkeypatch):
    pushed = []
    monkeypatch.setattr(defs, "build_day", lambda *a: None)
    monkeypatch.setattr(defs, "push_success", lambda gatus: pushed.append(True))
    due = defs.scheduled_dates(datetime.now(UTC).date())
    instance = DagsterInstance.ephemeral()
    for feed in ("amtrak", "hudsonlink"):
        materialize(
            [defs.tides_package],
            partition_key=defs.partition_key(feed, due[feed]),
            instance=instance,
        )
        assert pushed == ([] if feed == "amtrak" else [True])


def test_run_storage_url_uses_psycopg2():
    from sqlalchemy.engine import make_url

    # The infra dagster.yaml passes a bare postgresql:// URL.
    assert make_url("postgresql://u:p@h/db").get_dialect().driver == "psycopg2"
