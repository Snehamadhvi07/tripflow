# tripflow — incremental batch pipeline with data-quality gates (Python, SQL)

A batch pipeline that turns daily taxi-trip files (NYC TLC yellow-taxi format) into clean, analyst-ready
tables. It is built around the problems that make real pipelines hard, not the happy path:

- **Re-running must be safe.** A pipeline that double-counts when it is retried cannot be trusted.
- **Data arrives late.** A trip from Monday can show up in Tuesday's file; Monday's numbers must update.
- **Sources re-send and break files.** Corrected files get re-delivered; columns appear and disappear.
- **Bad data must not reach dashboards**, but it must not silently vanish either.

```
 landing/*.csv
      │  ingest new or changed files (sha256 manifest)
      ▼
 ┌──────────┐  rows as received, all text, plus source file + row number
 │  bronze  │──────────────────────────────────────────┐ marks touched dates as pending
 └──────────┘                                          ▼
      │  per pending date: validate, type, de-duplicate      ┌───────────────┐
      ▼                                                      │ pending_dates │
 ┌──────────┐   ┌────────────┐                               └───────────────┘
 │  silver  │   │ quarantine │  every rejected row + reason
 └──────────┘   └────────────┘
      │  quality gate: quarantine rate, reconciliation, empty output
      ▼
 ┌──────────┐  gold_daily_zone (trips, revenue, averages per pickup zone)
 │   gold   │  gold_hourly     (demand and average speed per hour)
 └──────────┘
```

## Demo

`make demo` generates a week of messy files and runs the pipeline twice:

```
run 1: success
  files  loaded=7 skipped=0 rejected=0
  built 2024-01-01: 2020 bronze -> 1960 silver, 33 quarantined, 27 duplicates
  built 2024-01-02: 2021 bronze -> 1965 silver, 28 quarantined, 28 duplicates
  ...
-- running again: nothing new, nothing changes
run 2: success
  files  loaded=0 skipped=7 rejected=0

== Quarantine reasons
                 reason  rows
     unparseable_pickup    55
          negative_fare    54
           bad_distance    52
           unknown_zone    47
  non_positive_duration    39
    bad_passenger_count    31

== Schema events
                       file_name               kind          detail
  yellow_tripdata_2024-01-04.csv  unexpected_column  airport_fee_v2
```

The generated data is deliberately dirty: ~3% of trips arrive a day late, ~1% are duplicated within a file,
some of yesterday's rows are re-sent, ~2% are invalid, and one file has an extra column.

## Design decisions (interview notes)

**Idempotency comes from rebuilding, not from deltas.** For every affected pickup date the pipeline deletes
that date's silver, quarantine and gold rows and rebuilds them from *all* bronze rows for that date, inside
one transaction. The output depends only on what is in bronze, never on what ran before — so a rerun, a late
row and a re-delivered file are all the same operation. `test_rerun_is_a_no_op` compares every table before
and after a second run.

**Files are identified by name and content.** The manifest stores each file's sha256. Same name and same
hash: skipped. Same name, new hash (a corrected re-delivery): its old bronze rows are deleted and every
date they touched is rebuilt. A broken re-delivery is rejected and the last good rows stay.

**Pending dates are written with the data.** Ingesting a file inserts its bronze rows *and* the dates it
touched into `pending_dates` in the same transaction. The transform step drains that table. If the process
dies between the two steps, the next run still knows exactly what to rebuild — nothing depends on in-memory
state.

**Late data is handled by partitioning on event time.** Rows are grouped by *pickup date* (when the trip
happened), not by file date (when it arrived). A Monday trip in Tuesday's file marks Monday as pending, and
Monday's gold numbers change. `test_late_rows_rebuild_the_earlier_date`.

**De-duplication uses a natural key.** A trip's key is a hash of vendor, pickup and dropoff time, zones,
distance and fare — the fields that identify the trip, not the ones a source might correct (like tip).
The earliest-ingested copy wins, so the choice is stable across rebuilds.

**Nothing is silently dropped.** Each date must reconcile: `bronze = silver + quarantined + duplicates`.
A mismatch raises `ReconciliationError` — that is a pipeline bug, never bad data. Invalid rows land in
`quarantine` with a reason, so "why is this number lower than expected?" has an answer.

**A quality gate protects readers.** If a date's quarantine rate exceeds a threshold (default 5%) or it
produces no valid rows, that date's transaction is rolled back: dashboards keep showing the last good
version, the failure is logged in `dq_failures`, the date stays pending and is retried on every run, and
the CLI exits non-zero so an orchestrator can alert. `--force` publishes anyway after a human has looked.

**Schema drift: strict about what matters, lenient about the rest.** A file missing a required column
(timestamps, zones, distance, fare) is rejected whole. Unknown extra columns are logged in `schema_events`
and ignored, so an upstream addition does not break the pipeline. Missing optional columns become NULL.

**Silver and gold are rebuilt in one transaction**, so a reader never sees new silver with old gold.

## Run it

Python 3.11+, standard library only (pytest for the tests).

```bash
make test                 # 20 tests
make demo                 # generate a week of data, run twice, print the report
make report               # report on the current warehouse

python -m tripflow generate --days 30 --trips-per-day 5000 --drift-day 10
python -m tripflow run --max-quarantine-rate 0.03
sqlite3 data/warehouse.db "SELECT * FROM gold_hourly WHERE pickup_date = '2024-01-02' ORDER BY hour"
```

## Project layout

```
tripflow/schema.py    file contract: column names, required columns
tripflow/bronze.py    ingest: manifest, re-delivery, schema checks, pending dates
tripflow/silver.py    validation rules, typing, natural-key de-duplication
tripflow/gold.py      aggregates (SQL)
tripflow/quality.py   reconciliation + quality gate
tripflow/pipeline.py  one run: ingest, then rebuild pending dates
tripflow/generate.py  synthetic messy data in TLC format
tests/                pipeline behaviour + validation rules
```

## What I would add next

- Swap SQLite for DuckDB or Parquet files partitioned by date, and point it at the real TLC monthly files.
- Run it from an orchestrator (Airflow or Dagster) with one task per layer and alerting on exit code 1.
- Column-level statistics per run (null rates, value ranges) to catch drift that passes validation.
- A small dbt-style layer so gold models are plain SQL files with tests.
