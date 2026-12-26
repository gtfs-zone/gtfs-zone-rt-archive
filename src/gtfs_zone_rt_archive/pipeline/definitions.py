"""Dagster entrypoint: one tides_package partition per feed and service date, and
one asset per replayed prediction variant on the same partitions.

The 16:00 UTC schedule builds each enabled feed's service date
`build_lag_days` before today. Any other range is rebuilt with a partition
backfill; raw recordings are kept forever. The Gatus heartbeat is pushed after
a run once every enabled feed's scheduled date has been built.

The variants come from methods.yaml. Their assets, `predictions/<variant>`, read
the published package, so each can be backfilled alone. Rebuilding a package
takes its variants off the index; `replay_rebuilt` replays those that the
rebuilding run did not include.
"""

from datetime import UTC, date, datetime, timedelta

from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetRecordsFilter,
    AssetsDefinition,
    DailyPartitionsDefinition,
    DefaultScheduleStatus,
    DefaultSensorStatus,
    Definitions,
    MaterializeResult,
    MetadataValue,
    MultiPartitionKey,
    MultiPartitionsDefinition,
    RunRequest,
    ScheduleEvaluationContext,
    SensorDefinition,
    SensorEvaluationContext,
    SensorResult,
    StaticPartitionsDefinition,
    asset,
    define_asset_job,
    multiprocess_executor,
    schedule,
    sensor,
)
from gtfs_zone_rt_delay_estimator.variants import VariantSpec

from gtfs_zone_rt_archive.config import BuildSettings, FeedsFile
from gtfs_zone_rt_archive.heartbeat import push_success
from gtfs_zone_rt_archive.publish import (
    BASE_URL,
    build_day,
    package_prefix,
    unlist_variants,
)
from gtfs_zone_rt_archive.replay import load_methods, publish_manifest, replay_day
from gtfs_zone_rt_archive.upload import s3_store

SETTINGS = BuildSettings.from_env()
FEEDS = FeedsFile.load(SETTINGS.feeds)
VARIANTS = load_methods(SETTINGS.methods, FEEDS)
# The first day the kcfam recordings cover.
FIRST_DATE = "2026-10-12"

partitions = MultiPartitionsDefinition(
    {
        "feed": StaticPartitionsDefinition(sorted(FEEDS.feeds)),
        "date": DailyPartitionsDefinition(start_date=FIRST_DATE),
    }
)


def partition_key(feed: str, day: str) -> MultiPartitionKey:
    return MultiPartitionKey({"feed": feed, "date": day})


def scheduled_dates(today: date) -> dict[str, str]:
    """The service date the schedule builds today, per enabled feed."""
    return {
        name: (today - timedelta(days=feed.build_lag_days)).isoformat()
        for name, feed in FEEDS.enabled().items()
    }


@asset(partitions_def=partitions)
def tides_package(context: AssetExecutionContext) -> MaterializeResult:
    """Build one feed's service day from the raw bucket and publish it."""
    keys = context.partition_key.keys_by_dimension
    name, d = keys["feed"], date.fromisoformat(keys["date"])
    tides = s3_store(SETTINGS.tides)
    entry = build_day(s3_store(SETTINGS.raw), tides, name, FEEDS.feeds[name], d)

    # A day without recording still counts: the recorder has its own heartbeat.
    done = context.instance.get_materialized_partitions(context.asset_key)
    done.add(context.partition_key)
    missing = [
        f"{feed}/{day}"
        for feed, day in scheduled_dates(datetime.now(UTC).date()).items()
        if partition_key(feed, day) not in done
    ]
    if missing:
        context.log.info("not pushing the heartbeat, not built: %s", ", ".join(missing))
    else:
        push_success(SETTINGS.gatus)

    url = f"{BASE_URL}/{package_prefix(name, d)}/datapackage.json"
    return MaterializeResult(
        metadata={
            "published": entry is not None,
            **(
                {
                    **entry,
                    "package": MetadataValue.url(url),
                }
                if entry
                else {}
            ),
        }
    )


def runs_on(spec: VariantSpec, feed: str) -> bool:
    return spec.feeds is None or feed in spec.feeds


def variant_key(spec: VariantSpec) -> AssetKey:
    return AssetKey(["predictions", spec.id])


def variant_asset(spec: VariantSpec) -> AssetsDefinition:
    variant = spec.build()

    @asset(
        key=variant_key(spec),
        deps=[tides_package],
        partitions_def=partitions,
        group_name="predictions",
        description=variant.meta.summary["en"],
        code_version=f"{variant.meta.version}-{variant.params_hash}",
    )
    def predictions(context: AssetExecutionContext) -> MaterializeResult:
        keys = context.partition_key.keys_by_dimension
        name, d = keys["feed"], date.fromisoformat(keys["date"])
        tides = s3_store(SETTINGS.tides)
        if not runs_on(spec, name):
            context.log.info("%s is not replayed on %s", spec.id, name)
            unlist_variants(tides, name, d, spec.id)
            return MaterializeResult(metadata={"published": False})
        publish_manifest(tides, [s.build() for s in VARIANTS])
        lag = FEEDS.feeds[name].build_lag_days
        entry = replay_day(tides, name, d, variant, lag)
        return MaterializeResult(
            metadata={"published": entry is not None, **(entry or {})}
        )

    return predictions


variant_assets = [variant_asset(spec) for spec in VARIANTS]

tides_job = define_asset_job("tides", selection=[tides_package, *variant_assets])


# After feed-catalog (09:00), timetable-sites (11:00) and crimes (14:00).
@schedule(
    job=tides_job,
    cron_schedule="0 16 * * *",
    execution_timezone="UTC",
    default_status=DefaultScheduleStatus.RUNNING,
)
def daily_tides(context: ScheduleEvaluationContext) -> list[RunRequest]:
    today = context.scheduled_execution_time.date()
    return [
        RunRequest(
            run_key=f"{name}-{day}",
            partition_key=partition_key(name, day),
            asset_selection=[
                tides_package.key,
                *(variant_key(spec) for spec in VARIANTS if runs_on(spec, name)),
            ],
        )
        for name, day in sorted(scheduled_dates(today).items())
    ]


def rebuilt_sensor() -> SensorDefinition:
    """Replays the variants of a day whose package was built without them."""

    @sensor(
        job=define_asset_job("replay", selection=variant_assets),
        minimum_interval_seconds=60,
        default_status=DefaultSensorStatus.RUNNING,
    )
    def replay_rebuilt(context: SensorEvaluationContext) -> SensorResult:
        fetch = context.instance.fetch_materializations
        if context.cursor is None:
            # Days built before the sensor existed are left to a backfill.
            latest = fetch(tides_package.key, limit=1).records
            return SensorResult(cursor=str(latest[0].storage_id if latest else 0))
        records = fetch(
            AssetRecordsFilter(
                asset_key=tides_package.key, after_storage_id=int(context.cursor)
            ),
            limit=100,
            ascending=True,
        ).records
        requests = []
        for record in records:
            run = context.instance.get_run_by_id(record.run_id)
            # No selection means the run covers its whole job.
            if run is None or run.asset_selection is None or not record.partition_key:
                continue
            key = partitions.get_partition_key_from_str(record.partition_key)
            missing = [
                variant_key(spec)
                for spec in VARIANTS
                if runs_on(spec, key.keys_by_dimension["feed"])
                and variant_key(spec) not in run.asset_selection
            ]
            if missing:
                requests.append(
                    RunRequest(
                        run_key=str(record.storage_id),
                        partition_key=key,
                        asset_selection=missing,
                    )
                )
        cursor = str(records[-1].storage_id) if records else context.cursor
        return SensorResult(run_requests=requests, cursor=cursor)

    return replay_rebuilt


defs = Definitions(
    assets=[tides_package, *variant_assets],
    jobs=[tides_job],
    schedules=[daily_tides],
    sensors=[rebuilt_sensor()] if variant_assets else [],
    # Every step of a run shares the code server pod's memory. A process per
    # step returns it, and one variant that fails leaves the others running.
    executor=multiprocess_executor.configured({"max_concurrent": 1}),
)
