"""Warehouse connection and table definitions (SQLite)."""

import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone

DDL = """
-- Every file ever seen. A file is identified by name; its sha256 tells us whether it changed.
CREATE TABLE IF NOT EXISTS ingested_files (
    file_name   TEXT PRIMARY KEY,
    sha256      TEXT NOT NULL,
    status      TEXT NOT NULL CHECK (status IN ('loaded', 'rejected')),
    rows        INTEGER NOT NULL DEFAULT 0,
    detail      TEXT,
    run_id      INTEGER NOT NULL,
    ingested_at TEXT NOT NULL
);

-- Bronze: rows exactly as received (all text), plus where they came from.
CREATE TABLE IF NOT EXISTS bronze_trips (
    source_file     TEXT NOT NULL,
    row_num         INTEGER NOT NULL,
    ingested_at     TEXT NOT NULL,
    vendor_id       TEXT,
    pickup_ts       TEXT,
    dropoff_ts      TEXT,
    passenger_count TEXT,
    trip_distance   TEXT,
    pu_location_id  TEXT,
    do_location_id  TEXT,
    payment_type    TEXT,
    fare_amount     TEXT,
    tip_amount      TEXT,
    total_amount    TEXT,
    pickup_date     TEXT,  -- NULL when the pickup timestamp could not be parsed
    PRIMARY KEY (source_file, row_num)
);
CREATE INDEX IF NOT EXISTS bronze_trips_pickup_date ON bronze_trips (pickup_date);

-- Dates whose bronze rows changed and whose silver/gold must be rebuilt.
-- Written in the same transaction as the bronze rows, so a crash can never lose a rebuild.
CREATE TABLE IF NOT EXISTS pending_dates (
    pickup_date TEXT PRIMARY KEY
);

-- Silver: valid, typed, de-duplicated trips.
CREATE TABLE IF NOT EXISTS silver_trips (
    trip_key        TEXT PRIMARY KEY,
    pickup_date     TEXT NOT NULL,
    vendor_id       INTEGER,
    pickup_ts       TEXT NOT NULL,
    dropoff_ts      TEXT NOT NULL,
    duration_min    REAL NOT NULL,
    passenger_count INTEGER,
    trip_distance   REAL NOT NULL,
    pu_location_id  INTEGER NOT NULL,
    do_location_id  INTEGER NOT NULL,
    payment_type    INTEGER,
    fare_amount     REAL NOT NULL,
    tip_amount      REAL,
    total_amount    REAL,
    source_file     TEXT NOT NULL,
    row_num         INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS silver_trips_pickup_date ON silver_trips (pickup_date);

-- Rows that failed validation, with the reason. Nothing is silently dropped.
CREATE TABLE IF NOT EXISTS quarantine (
    source_file TEXT NOT NULL,
    row_num     INTEGER NOT NULL,
    pickup_date TEXT,
    reason      TEXT NOT NULL,
    PRIMARY KEY (source_file, row_num)
);
CREATE INDEX IF NOT EXISTS quarantine_pickup_date ON quarantine (pickup_date);

-- Gold: what analysts query.
CREATE TABLE IF NOT EXISTS gold_daily_zone (
    pickup_date      TEXT NOT NULL,
    pu_location_id   INTEGER NOT NULL,
    trips            INTEGER NOT NULL,
    revenue          REAL NOT NULL,
    avg_fare         REAL NOT NULL,
    avg_distance     REAL NOT NULL,
    avg_duration_min REAL NOT NULL,
    PRIMARY KEY (pickup_date, pu_location_id)
);
CREATE TABLE IF NOT EXISTS gold_hourly (
    pickup_date   TEXT NOT NULL,
    hour          INTEGER NOT NULL,
    trips         INTEGER NOT NULL,
    avg_speed_mph REAL NOT NULL,
    PRIMARY KEY (pickup_date, hour)
);

-- Per-date bookkeeping from the last successful build: bronze = silver + quarantined + duplicates.
CREATE TABLE IF NOT EXISTS date_stats (
    pickup_date      TEXT PRIMARY KEY,
    bronze_rows      INTEGER NOT NULL,
    silver_rows      INTEGER NOT NULL,
    quarantined_rows INTEGER NOT NULL,
    duplicate_rows   INTEGER NOT NULL,
    run_id           INTEGER NOT NULL,
    built_at         TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS runs (
    run_id         INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at     TEXT NOT NULL,
    finished_at    TEXT,
    status         TEXT NOT NULL,
    files_loaded   INTEGER NOT NULL DEFAULT 0,
    files_skipped  INTEGER NOT NULL DEFAULT 0,
    files_rejected INTEGER NOT NULL DEFAULT 0,
    dates_built    INTEGER NOT NULL DEFAULT 0,
    dates_blocked  INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS schema_events (
    run_id     INTEGER NOT NULL,
    file_name  TEXT NOT NULL,
    kind       TEXT NOT NULL,
    detail     TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dq_failures (
    run_id      INTEGER NOT NULL,
    pickup_date TEXT NOT NULL,
    check_name  TEXT NOT NULL,
    observed    REAL NOT NULL,
    threshold   REAL NOT NULL,
    created_at  TEXT NOT NULL
);
"""


def connect(path: str) -> sqlite3.Connection:
    """Open the warehouse and create tables if needed.

    isolation_level=None turns off the sqlite3 module's implicit transactions;
    every transaction in this project is opened explicitly with `transaction()`.
    """
    conn = sqlite3.connect(path, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA foreign_keys = ON")
    conn.executescript(DDL)
    return conn


@contextmanager
def transaction(conn: sqlite3.Connection):
    """BEGIN IMMEDIATE ... COMMIT, or ROLLBACK if the block raises."""
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield conn
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    conn.execute("COMMIT")


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")
