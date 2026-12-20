"""Command line: python -m tripflow {generate,run,report}"""

import argparse
import sys
from pathlib import Path

from tripflow import db, generate, pipeline, report


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="tripflow")
    sub = p.add_subparsers(dest="cmd", required=True)

    g = sub.add_parser("generate", help="write synthetic daily landing files")
    g.add_argument("--out", default="data/landing")
    g.add_argument("--days", type=int, default=7)
    g.add_argument("--trips-per-day", type=int, default=2000)
    g.add_argument("--seed", type=int, default=7)
    g.add_argument("--drift-day", type=int, default=None, help="add an unexpected column on this day (0-based)")

    r = sub.add_parser("run", help="ingest new files and rebuild affected dates")
    r.add_argument("--landing", default="data/landing")
    r.add_argument("--db", default="data/warehouse.db")
    r.add_argument("--max-quarantine-rate", type=float, default=0.05)
    r.add_argument("--force", action="store_true", help="publish dates even if quality checks fail")

    rp = sub.add_parser("report", help="print the data-quality report")
    rp.add_argument("--db", default="data/warehouse.db")

    a = p.parse_args(argv)

    if a.cmd == "generate":
        files = generate.generate(Path(a.out), a.days, trips_per_day=a.trips_per_day, seed=a.seed,
                                  drift_day=a.drift_day)
        print(f"wrote {len(files)} files to {a.out}")
        return 0

    Path(a.db).parent.mkdir(parents=True, exist_ok=True)
    conn = db.connect(a.db)

    if a.cmd == "report":
        print(report.render(conn))
        return 0

    s = pipeline.run(conn, Path(a.landing), a.max_quarantine_rate, a.force)
    print(f"run {s.run_id}: {s.status}")
    print(f"  files  loaded={len(s.loaded)} skipped={len(s.skipped)} rejected={len(s.rejected)}")
    for name in s.rejected:
        print(f"  rejected {name}")
    for st in s.built:
        print(f"  built {st.pickup_date}: {st.bronze_rows} bronze -> {st.silver_rows} silver, "
              f"{st.quarantined_rows} quarantined, {st.duplicate_rows} duplicates")
    for day, fails in s.blocked.items():
        why = ", ".join(f"{f.check}={f.observed} (max {f.threshold})" for f in fails)
        print(f"  BLOCKED {day}: {why}")
    return 1 if s.blocked else 0


if __name__ == "__main__":
    sys.exit(main())
