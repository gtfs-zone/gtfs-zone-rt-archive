# Changelog

## v0.9.0 (2026-12-27)

### Feat

- **replay**: replay with estimator v0.7.0

## v0.8.0 (2026-12-26)

### Feat

- **replay**: replay with estimator v0.6.1

## v0.7.0 (2026-12-26)

### Feat

- describe the archive as a Data Package instead of dataset.json
- point dataset.json at its schema
- publish dataset.json and catalog feed ids

## v0.6.0 (2026-12-25)

### Feat

- **pipeline**: replay prediction variants over each published day
- **gtfs**: read calendar and calendar_dates for the trips running on a date

### Fix

- **replay**: learn from the same earlier days as the live worker
- **gtfs**: count schedule times from noon minus 12 hours
- **tides**: assign fixes to trips per vehicle by position and schedule

## v0.5.0 (2026-12-13)

### Feat

- **tides**: record actual_source on stop_visits

### Fix

- **tides**: keep the latest trip for duplicate vehicle pings
- **gtfs**: draw trip lines from shapes.txt
- **gtfs**: retime stops whose stop_timezone disagrees with their location
- **actuals**: drop out-of-order fixes instead of clamping
- **tides**: use start_date only inside the trip instance span
- **tides**: check stop_id before trusting stop_sequence

## v0.4.0 (2026-11-22)

### Feat

- **recorder**: record per-feed upstream URLs as raw up lines

## v0.3.1 (2026-11-13)

### Fix

- **tides**: re-read Eastern wall-clock VehiclePosition timestamps

## v0.3.0 (2026-11-11)

### Feat

- **tides**: per-bucket S3 endpoint and the rt-archive.gtfs.zone host
- **tides**: write scheduled_stop_sequence on stop_time_predictions

## v0.2.1 (2026-11-05)

### Fix

- **pipeline**: pin sqlalchemy below 2.1 for the psycopg2 run storage

## v0.2.0 (2026-11-05)

### Feat

- **pipeline**: add the Dagster code location with a daily schedule
- **tides**: build and publish TIDES packages from the raw bucket

### Refactor

- **store**: parse segments from any binary stream

## v0.1.0 (2026-11-05)

### Feat

- **recorder**: poll enabled feeds into the raw bucket
- **heartbeat**: push recorder health to Gatus once a minute
- **upload**: sweep closed segments and static files to the raw bucket
- **config**: add feeds.yaml model and env settings
- **store**: add hourly zstd JSONL store

### Fix

- **store**: compress one segment at a time
