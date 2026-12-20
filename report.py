"""Plain-text data-quality report."""

import sqlite3


def _table(rows: list[sqlite3.Row], cols: list[str]) -> str:
    if not rows:
        return "  (none)\n"
    data = [[str(r[c]) for c in cols] for r in rows]
    widths = [max(len(c), *(len(d[i]) for d in data)) for i, c in enumerate(cols)]
    line = lambda vals: "  " + "  ".join(v.rjust(w) for v, w in zip(vals, widths))
    return "\n".join([line(cols), line(["-" * w for w in widths]), *map(line, data)]) + "\n"


def render(conn: sqlite3.Connection) -> str:
    out = ["== Dates (bronze = silver + quarantined + duplicates)"]
    out.append(_table(conn.execute(
        """SELECT pickup_date, bronze_rows, silver_rows, quarantined_rows, duplicate_rows,
                  printf('%.2f%%', 100.0 * quarantined_rows / MAX(bronze_rows, 1)) AS quarantine_pct
           FROM date_stats ORDER BY pickup_date""").fetchall(),
        ["pickup_date", "bronze_rows", "silver_rows", "quarantined_rows", "duplicate_rows", "quarantine_pct"]))

    out.append("== Quarantine reasons")
    out.append(_table(conn.execute(
        "SELECT reason, COUNT(*) AS rows FROM quarantine GROUP BY reason ORDER BY rows DESC").fetchall(),
        ["reason", "rows"]))

    out.append("== Pending dates (blocked by a quality check, will retry next run)")
    out.append(_table(conn.execute(
        """SELECT p.pickup_date, f.check_name, f.observed, f.threshold
           FROM pending_dates p
           LEFT JOIN dq_failures f ON f.pickup_date = p.pickup_date
                AND f.run_id = (SELECT MAX(run_id) FROM dq_failures WHERE pickup_date = p.pickup_date)
           ORDER BY p.pickup_date""").fetchall(),
        ["pickup_date", "check_name", "observed", "threshold"]))

    out.append("== Schema events")
    out.append(_table(conn.execute(
        "SELECT file_name, kind, detail FROM schema_events ORDER BY rowid").fetchall(),
        ["file_name", "kind", "detail"]))

    out.append("== Recent runs")
    out.append(_table(conn.execute(
        """SELECT run_id, status, files_loaded, files_skipped, files_rejected, dates_built, dates_blocked
           FROM runs ORDER BY run_id DESC LIMIT 5""").fetchall(),
        ["run_id", "status", "files_loaded", "files_skipped", "files_rejected", "dates_built", "dates_blocked"]))
    return "\n".join(out)
