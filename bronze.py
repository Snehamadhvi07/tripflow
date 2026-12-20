"""Bronze: load landing files into the warehouse exactly as received."""

import csv
import hashlib
import sqlite3
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

from tripflow import schema
from tripflow.db import now, transaction

BRONZE_COLS = list(schema.COLUMN_MAP.values())


@dataclass
class IngestResult:
    status: str  # loaded | reloaded | skipped | rejected
    rows: int = 0
    dates: set[str] = field(default_factory=set)
    detail: str = ""


def file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def pickup_date(raw: str | None) -> str | None:
    try:
        return datetime.strptime((raw or "").strip(), schema.TS_FORMAT).date().isoformat()
    except ValueError:
        return None


def ingest_file(conn: sqlite3.Connection, path: Path, run_id: int) -> IngestResult:
    """Load one landing file.

    - Same name, same content as before: skipped (re-running is a no-op).
    - Same name, new content (a corrected re-delivery): the old rows are replaced.
    - Missing a required column: the whole file is rejected and nothing is loaded.

    Bronze rows, the manifest entry and the dates to rebuild are written in one
    transaction, so a crash leaves either all of them or none.
    """
    name = path.name
    sha = file_sha256(path)
    prev = conn.execute("SELECT sha256, status FROM ingested_files WHERE file_name = ?", (name,)).fetchone()
    if prev and prev["sha256"] == sha:
        return IngestResult("skipped")

    with path.open(newline="") as f:
        reader = csv.reader(f)
        header = next(reader, [])
        rows = list(reader)

    missing, unexpected = schema.check_header(header)
    ts = now()

    if missing:
        detail = "missing required columns: " + ", ".join(missing)
        with transaction(conn):
            _record_manifest(conn, name, sha, "rejected", 0, detail, run_id, ts)
            conn.execute(
                "INSERT INTO schema_events VALUES (?, ?, 'missing_column', ?, ?)",
                (run_id, name, ", ".join(missing), ts),
            )
        return IngestResult("rejected", detail=detail)

    positions = {col: i for i, col in enumerate(header)}
    with transaction(conn):
        dates: set[str] = set()
        # A rejected re-delivery leaves the last good rows in place, so check for rows, not status.
        replacing = prev is not None
        if replacing:
            # Every date the old version touched must be rebuilt without its rows.
            dates |= {
                r[0]
                for r in conn.execute(
                    "SELECT DISTINCT pickup_date FROM bronze_trips WHERE source_file = ? AND pickup_date IS NOT NULL",
                    (name,),
                )
            }
            conn.execute("DELETE FROM bronze_trips WHERE source_file = ?", (name,))
            conn.execute("DELETE FROM quarantine WHERE source_file = ?", (name,))

        for col in unexpected:
            conn.execute(
                "INSERT INTO schema_events VALUES (?, ?, 'unexpected_column', ?, ?)",
                (run_id, name, col, ts),
            )

        batch = []
        unparseable = []
        for row_num, row in enumerate(rows, start=1):
            values = [_cell(row, positions.get(src)) for src in schema.COLUMN_MAP]
            d = pickup_date(values[1])
            if d is None:
                unparseable.append((name, row_num))
            else:
                dates.add(d)
            batch.append((name, row_num, ts, *values, d))

        placeholders = ", ".join("?" * (3 + len(BRONZE_COLS) + 1))
        conn.executemany(
            f"INSERT INTO bronze_trips (source_file, row_num, ingested_at, {', '.join(BRONZE_COLS)}, pickup_date) "
            f"VALUES ({placeholders})",
            batch,
        )
        # Rows without a usable pickup time belong to no date, so they are quarantined here.
        conn.executemany(
            "INSERT INTO quarantine (source_file, row_num, pickup_date, reason) VALUES (?, ?, NULL, 'unparseable_pickup')",
            unparseable,
        )
        conn.executemany("INSERT OR IGNORE INTO pending_dates VALUES (?)", [(d,) for d in dates])
        _record_manifest(conn, name, sha, "loaded", len(rows), None, run_id, ts)

    return IngestResult("reloaded" if replacing else "loaded", rows=len(rows), dates=dates)


def _cell(row: list[str], i: int | None) -> str | None:
    if i is None or i >= len(row):
        return None
    v = row[i].strip()
    return v or None


def _record_manifest(conn, name, sha, status, rows, detail, run_id, ts):
    conn.execute(
        """INSERT INTO ingested_files (file_name, sha256, status, rows, detail, run_id, ingested_at)
           VALUES (?, ?, ?, ?, ?, ?, ?)
           ON CONFLICT (file_name) DO UPDATE SET
             sha256 = excluded.sha256, status = excluded.status, rows = excluded.rows,
             detail = excluded.detail, run_id = excluded.run_id, ingested_at = excluded.ingested_at""",
        (name, sha, status, rows, detail, run_id, ts),
    )
