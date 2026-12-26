# gtfs-zone-rt-archive

Records GTFS-realtime feeds and publishes them as
[TIDES](https://github.com/TIDES-transit/TIDES) data packages.

- The recorder polls each enabled feed and stores raw responses as hourly
  zstd JSONL files in object storage.
- A daily Dagster job builds one TIDES data package per feed and service day:
  `trips_performed`, `stop_visits` (actual times from GPS, with
  `actual_source` telling observed from interpolated),
  `vehicle_locations` and `stop_time_predictions` (the feed's own
  predictions, defined in the
  [gtfs-zone/TIDES](https://github.com/gtfs-zone/TIDES/tree/gtfs-zone/predictions)
  fork).
- The same job replays each prediction variant listed in `methods.yaml` over
  the package, with the methods of
  [gtfs-zone-rt-delay-estimator](https://github.com/gtfs-zone/gtfs-zone-rt-delay-estimator).

Published packages are browsable at https://accuracy.rt.gtfs.zone.

## Recorder

```bash
uv run gtfs-zone-rt-archive record
```

| Env | Default | |
| --- | --- | --- |
| `RT_ARCHIVE_FEEDS` | `feeds.yaml` | feed list, see gtfs-zone-infra `gtfs/rt-archive/feeds.yaml` |
| `RT_ARCHIVE_DATA_DIR` | `data` | open hour and upload queue |
| `S3_ENDPOINT`, `S3_REGION` | -, `garage` | S3-compatible storage |
| `S3_BUCKET`, `S3_ACCESS_KEY`, `S3_SECRET_KEY` | - | raw bucket |
| `GATUS_URL`, `GATUS_ENDPOINT_KEY`, `GATUS_TOKEN` | unset | heartbeat; off when unset |

## TIDES build

A Dagster code location in feed-catalog's instance, one `tides_package`
partition per feed and service date, scheduled daily at 16:00 UTC for each
enabled feed's date `build_lag_days` back. Each variant is an asset
`predictions/<variant>` downstream of it, on the same partitions, and can be
backfilled alone. The `replay_rebuilt` sensor replays the variants of a day whose
package was rebuilt by a run that left them out.

```bash
uv run --with dagster-webserver==1.13.24 dagster dev -m gtfs_zone_rt_archive.pipeline.definitions
```

| Env | Default | |
| --- | --- | --- |
| `RT_ARCHIVE_FEEDS` | `feeds.yaml` | feed list, also the partition keys |
| `RT_ARCHIVE_METHODS` | unset | variants to replay, see gtfs-zone-infra `gtfs/rt-archive/methods.yaml`; none when unset |
| `S3_ENDPOINT`, `S3_REGION` | -, `garage` | S3-compatible storage |
| `RAW_S3_BUCKET`, `RAW_S3_ACCESS_KEY`, `RAW_S3_SECRET_KEY` | - | raw bucket (read) |
| `TIDES_S3_BUCKET`, `TIDES_S3_ACCESS_KEY`, `TIDES_S3_SECRET_KEY` | - | public bucket |
| `RAW_S3_ENDPOINT`, `RAW_S3_REGION`, `TIDES_S3_ENDPOINT`, `TIDES_S3_REGION` | `S3_ENDPOINT`, `S3_REGION` | per-bucket storage |
| `GATUS_URL`, `GATUS_ENDPOINT_KEY`, `GATUS_TOKEN` | unset | publish heartbeat |

## Published files

Served at `https://rt-archive.gtfs.zone/`:

| Path | |
| --- | --- |
| `datapackage.json` | the archive as a [Data Package](https://datapackage.org/), described below |
| `index.json` | every published package and replayed variant, described below |
| `methods.json` | the variants that are replayed now ([format](https://github.com/gtfs-zone/gtfs-zone-rt-delay-estimator/blob/main/docs/methods-json.md)) |
| `tides/<feed>/<date>/datapackage.json` | one feed's service day as a TIDES data package |
| `tides/<feed>/<date>/<table>.csv` | its tables ([columns](https://github.com/gtfs-zone/TIDES/tree/gtfs-zone/predictions/spec)), stored with `Content-Encoding: gzip` |
| `tides/<feed>/<date>/predictions/<variant>.csv` | a variant's predictions, with the columns, compression and headers of `stop_time_predictions.csv` and producer `gtfs.zone/<variant>` |
| `gtfs/<feed>/<sha8>.zip` | the GTFS snapshot a package was built against |

`index.json` has, under `feeds.<feed>`, `producer`, `feedId` (the feed's id in
feed-catalog, from `feed_id` in `feeds.yaml`; absent when unset) and `dates`. A
changed `feed_id` shows after the feed's next build. Under `dates.<date>`:

| Key | |
| --- | --- |
| `trips` | trips performed |
| `predictions` | rows of `stop_time_predictions.csv` |
| `coverage` | share of the day that was recorded, 0 to 1 |
| `variants` | replayed variants by id, absent when there are none |

A variant has the method's `version`, its `params_hash`, `rows`, and `bytes`: the
size of the gzipped CSV, which is what a download transfers. Rebuilding a package
drops its variants from the index until they are replayed. A `version` or
`params_hash` other than in `methods.json` is output of an earlier method or
params, and an id that is not there belongs to a variant no longer replayed.

The root `datapackage.json` follows
[Data Package v2](https://datapackage.org/standard/data-package/) and is listed at
<https://gtfs.zone/data/>. Its resources are `index.json` and `methods.json`, with
their size and sha256, not the daily packages. `created` is when `index.json` was
last written. `gtfs_zone` has the URL of the index, `documentation` and
`generators`: this package and gtfs-zone-rt-delay-estimator, which computes the
variants, with their versions. It is written after every change to either file.

## License

AGPL-3.0-or-later. See [LICENSE.txt](LICENSE.txt).
