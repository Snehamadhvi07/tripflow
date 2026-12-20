"""Gold: analyst-facing aggregates, rebuilt per pickup date from silver."""

import sqlite3


def rebuild_date(conn: sqlite3.Connection, day: str) -> None:
    """Replace one date's gold rows. Must run in the same transaction as the silver rebuild,
    so readers never see silver and gold disagree."""
    conn.execute("DELETE FROM gold_daily_zone WHERE pickup_date = ?", (day,))
    conn.execute("DELETE FROM gold_hourly WHERE pickup_date = ?", (day,))

    conn.execute(
        """
        INSERT INTO gold_daily_zone
        SELECT pickup_date,
               pu_location_id,
               COUNT(*),
               ROUND(SUM(COALESCE(total_amount, fare_amount)), 2),
               ROUND(AVG(fare_amount), 2),
               ROUND(AVG(trip_distance), 2),
               ROUND(AVG(duration_min), 1)
        FROM silver_trips
        WHERE pickup_date = ?
        GROUP BY pickup_date, pu_location_id
        """,
        (day,),
    )
    conn.execute(
        """
        INSERT INTO gold_hourly
        SELECT pickup_date,
               CAST(strftime('%H', pickup_ts) AS INTEGER),
               COUNT(*),
               ROUND(SUM(trip_distance) / (SUM(duration_min) / 60.0), 1)
        FROM silver_trips
        WHERE pickup_date = ?
        GROUP BY 1, 2
        """,
        (day,),
    )
