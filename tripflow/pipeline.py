"""One pipeline run: ingest new files, then rebuild every date they touched."""

import sqlite3
from dataclasses import dataclass, field
from pathlib import Path

from tripflow import bronze, gold, quality, silver
from tripflow.db import now, transaction


@dataclass
class RunSummary:
    run_id: int
    status: str = "running"
    loaded: list[str] = field(default_factory=list)
    skipped: list[str] = field(default_factory=list)
    rejected: list[str] = field(default_factory=list)
    built: list[silver.DateStats] = field(default_factory=list)
    blocked: dict[str, list[quality.Failure]] = field(default_factory=dict)


class _Blocked(Exception):
    def __init__(self, failures):
        self.failures = failures


def run(conn: sqlite3.Connection, landing: Path, max_quarantine_rate: float = 0.05,
        force: bool = False) -> RunSummary:
    """Run the pipeline once. Safe to run any number of times.

    Ingestion marks dates as pending; this step drains pending dates. A date that
    fails a quality check is rolled back and stays pending, so its previous silver
    and gold remain what readers see until the data is fixed (or `force` is used).
    """
    run_id = conn.execute(
        "INSERT INTO runs (started_at, status) VALUES (?, 'running') RETURNING run_id", (now(),)
    ).fetchone()[0]
    summary = RunSummary(run_id)

    for path in sorted(landing.glob("*.csv")):
        res = bronze.ingest_file(conn, path, run_id)
        {"loaded": summary.loaded, "reloaded": summary.loaded,
         "skipped": summary.skipped, "rejected": summary.rejected}[res.status].append(path.name)

    pending = [r[0] for r in conn.execute("SELECT pickup_date FROM pending_dates ORDER BY pickup_date")]
    for day in pending:
        try:
            with transaction(conn):
                stats = silver.rebuild_date(conn, day)
                failures = quality.check(stats, max_quarantine_rate)
                if failures and not force:
                    raise _Blocked(failures)
                gold.rebuild_date(conn, day)
                conn.execute(
                    "INSERT OR REPLACE INTO date_stats VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (day, stats.bronze_rows, stats.silver_rows, stats.quarantined_rows,
                     stats.duplicate_rows, run_id, now()),
                )
                conn.execute("DELETE FROM pending_dates WHERE pickup_date = ?", (day,))
            summary.built.append(stats)
        except _Blocked as b:
            summary.blocked[day] = b.failures
            with transaction(conn):
                conn.executemany(
                    "INSERT INTO dq_failures VALUES (?, ?, ?, ?, ?, ?)",
                    [(run_id, day, f.check, f.observed, f.threshold, now()) for f in b.failures],
                )

    summary.status = "blocked" if summary.blocked else "success"
    conn.execute(
        """UPDATE runs SET finished_at = ?, status = ?, files_loaded = ?, files_skipped = ?,
                          files_rejected = ?, dates_built = ?, dates_blocked = ?
           WHERE run_id = ?""",
        (now(), summary.status, len(summary.loaded), len(summary.skipped), len(summary.rejected),
         len(summary.built), len(summary.blocked), run_id),
    )
    return summary
