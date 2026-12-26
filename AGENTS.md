# AGENTS.md

Records GTFS-realtime feeds and publishes them as TIDES data packages for
prediction accuracy checks (consumed by gtfs-zone-rt-accuracy at
accuracy.rt.gtfs.zone).

## Layout

- **Recorder**: long-running process that polls the feeds listed in
  gtfs-zone-infra and writes raw hourly files to the private Garage bucket
  `rt-archive`.
- **TIDES build**: Dagster code location in feed-catalog's Dagster instance,
  one daily partition per feed, writing to the public R2 bucket served at
  `rt-archive.gtfs.zone`. One more asset per prediction variant replays the day.
- **Handoff format**: TIDES CSV plus the `stop_time_predictions` table from
  the `gtfs-zone/predictions` branch of
  [gtfs-zone/TIDES](https://github.com/gtfs-zone/TIDES).

## Commands

```bash
scripts/check.sh                 # ruff, vulture, deptry, pytest (pre-commit and CI)
uv run gtfs-zone-rt-archive record
```

## Recorder

`recorder.py` runs one thread per enabled feed in `feeds.yaml`
(`config.py`). Each poll writes raw lines through `store.Writer`; a closed
hour is compressed to `.jsonl.zst` and `upload.Uploader` sweeps the data dir
into `raw/<feed>/` of the raw bucket, deleting local files once verified.
`heartbeat.py` pushes per-feed health to Gatus once a minute. The raw line
format is in the `store.py` docstring.

## TIDES build

`pipeline/definitions.py` partitions `tides_package` by feed and service
date. `publish.build_day` picks the GTFS snapshot live at local noon
(`gtfs.py`), reads the raw hours from local midnight of D (or the service
day's start, noon minus 12 h, when that is earlier) to midnight of
D + build_lag_days + 1 (`raw.py`), feeds the polls to `tides.DayBuilder` and
uploads the package, `index.json` and, last, the root `datapackage.json`. Actuals are `actuals.actual_times()`, a
port of the pollers' scratch `build.py`, over each vehicle's fixes in a
trip's schedule window; `DayBuilder._assign` gives each trip the vehicle of
its route that ran it, tagged or not (untagged trips come from the calendar).
Output columns follow the schemas
vendored in `schemas/` from the TIDES fork commit `publish.TIDES_REF`; refresh
both together.

## Replay

`replay.py` runs one variant of gtfs-zone-infra's `methods.yaml` over a published
day, reading only the public bucket, and adds it to the day's `index.json` entry.
The methods and the engine are in gtfs-zone-rt-delay-estimator, pinned by tag in
`pyproject.toml`; a variant whose method the pinned version lacks stops the code
location from loading.

- Every write of `index.json` goes through `publish.edit_index`, a conditional put
  that retries, so concurrent steps and runs keep each other's entries.
- `publish.publish_root_package` rewrites the root `datapackage.json` (not a day's
  own) after every change to `index.json` or `methods.json`; a new writer of either
  must call it.
- `build_day` takes the day's variants off the index before its first upload. A
  replay lists its variant only if the package is still the one it read.
- Runs execute in the code server pod, one step at a time (`executor` in
  `definitions.py`), so a step may use what is left of that pod's memory limit.

## Conventions

- **Commits**: Conventional Commits, enforced by the `commit-msg` hook. Never add
  Co-Authored-By trailers. Setup is in [CONTRIBUTING.md](CONTRIBUTING.md).
- **Logging**: module loggers are named `log`, never `logger`.
- **Cross-repo work**: sibling gtfs.zone repos live under the same parent
  directory and may be read and edited when a change spans repos.
- **Plans**: write plans to `CURRENT_PLAN.md` at the repo root as a
  checklist (`- [ ]`), ticked off as work lands. It is neither tracked nor
  gitignored: never stage or commit it. This repo's plan is the central plan
  for the recorder, TIDES fork, accuracy frontend, infra and homepage work.
