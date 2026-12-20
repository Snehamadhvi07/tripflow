from conftest import HEADER, count, trip, write_csv

from tripflow import generate, pipeline


def snapshot(conn):
    return {
        t: conn.execute(f"SELECT * FROM {t} ORDER BY 1, 2").fetchall()
        for t in ("silver_trips", "quarantine", "gold_daily_zone", "gold_hourly")
    }


def test_rerun_is_a_no_op(conn, landing):
    generate.generate(landing, days=3, trips_per_day=300)
    first = pipeline.run(conn, landing)
    before = snapshot(conn)

    second = pipeline.run(conn, landing)

    assert len(first.loaded) == 3 and first.status == "success"
    assert second.loaded == [] and len(second.skipped) == 3 and second.built == []
    assert snapshot(conn) == before


def test_every_bronze_row_is_accounted_for(conn, landing):
    generate.generate(landing, days=4, trips_per_day=300, drift_day=1)
    pipeline.run(conn, landing)

    for day, bronze, silver, quarantined, dups in conn.execute(
        "SELECT pickup_date, bronze_rows, silver_rows, quarantined_rows, duplicate_rows FROM date_stats"
    ):
        assert bronze == count(conn, "SELECT COUNT(*) FROM bronze_trips WHERE pickup_date = ?", day)
        assert silver == count(conn, "SELECT COUNT(*) FROM silver_trips WHERE pickup_date = ?", day)
        assert bronze == silver + quarantined + dups
    assert count(conn, "SELECT SUM(trips) FROM gold_daily_zone") == count(conn, "SELECT COUNT(*) FROM silver_trips")


def test_invalid_rows_are_quarantined_with_a_reason(conn, landing):
    write_csv(landing / "day1.csv", [
        trip(),
        trip(fare=-5),
        trip(pickup="2024-01-01 09:00:00", dropoff="2024-01-01 08:00:00"),
        trip(pu=0),
        trip(passengers=12),
        trip(distance=-1),
        trip(pickup="N/A"),
        trip(pickup="2024-01-01 08:00:00", dropoff="2024-01-01 20:00:00"),
    ])
    pipeline.run(conn, landing, max_quarantine_rate=1.0)

    reasons = sorted(r[0] for r in conn.execute("SELECT reason FROM quarantine"))
    assert reasons == sorted([
        "negative_fare", "non_positive_duration", "unknown_zone", "bad_passenger_count",
        "bad_distance", "unparseable_pickup", "duration_too_long",
    ])
    assert count(conn, "SELECT COUNT(*) FROM silver_trips") == 1


def test_same_trip_in_two_files_is_kept_once(conn, landing):
    write_csv(landing / "a.csv", [trip(), trip(fare=20)])
    write_csv(landing / "b.csv", [trip()])  # re-sent by the source next day
    pipeline.run(conn, landing)

    assert count(conn, "SELECT COUNT(*) FROM silver_trips") == 2
    assert count(conn, "SELECT duplicate_rows FROM date_stats") == 1
    # The earliest-ingested copy is the one kept.
    assert count(conn, "SELECT COUNT(*) FROM silver_trips WHERE source_file = 'a.csv'") == 2


def test_late_rows_rebuild_the_earlier_date(conn, landing):
    write_csv(landing / "d1.csv", [trip(), trip(fare=20)])
    pipeline.run(conn, landing)
    assert count(conn, "SELECT trips FROM gold_daily_zone WHERE pickup_date = '2024-01-01'") == 2

    # Day 2's file arrives with one trip that actually happened on day 1.
    write_csv(landing / "d2.csv", [
        trip(pickup="2024-01-02 10:00:00", dropoff="2024-01-02 10:15:00"),
        trip(pickup="2024-01-01 23:50:00", dropoff="2024-01-02 00:10:00", fare=30),
    ])
    s = pipeline.run(conn, landing)

    assert [st.pickup_date for st in s.built] == ["2024-01-01", "2024-01-02"]
    assert count(conn, "SELECT trips FROM gold_daily_zone WHERE pickup_date = '2024-01-01'") == 3
    assert count(conn, "SELECT trips FROM gold_daily_zone WHERE pickup_date = '2024-01-02'") == 1


def test_redelivered_file_replaces_its_old_rows(conn, landing):
    path = write_csv(landing / "d1.csv", [trip(), trip(fare=-1), trip(fare=20)])
    pipeline.run(conn, landing, max_quarantine_rate=1.0)
    assert count(conn, "SELECT COUNT(*) FROM quarantine") == 1

    # The source fixes the bad row and re-sends a file with the same name.
    write_csv(path, [trip(), trip(fare=15), trip(fare=20)])
    s = pipeline.run(conn, landing, max_quarantine_rate=1.0)

    assert s.loaded == ["d1.csv"]
    assert count(conn, "SELECT COUNT(*) FROM bronze_trips") == 3
    assert count(conn, "SELECT COUNT(*) FROM quarantine") == 0
    assert count(conn, "SELECT COUNT(*) FROM silver_trips") == 3


def test_file_missing_a_required_column_is_rejected(conn, landing):
    header = [c for c in HEADER if c != "fare_amount"]
    write_csv(landing / "bad.csv", [[1, "2024-01-01 08:00:00", "2024-01-01 08:20:00", 1, 2.1, 132, 236, 1, 2, 18]],
              header=header)
    s = pipeline.run(conn, landing)

    assert s.rejected == ["bad.csv"]
    assert count(conn, "SELECT COUNT(*) FROM bronze_trips") == 0
    assert count(conn, "SELECT detail FROM schema_events WHERE kind = 'missing_column'") == "fare_amount"
    # Re-running does not retry an unchanged rejected file.
    assert pipeline.run(conn, landing).skipped == ["bad.csv"]


def test_unexpected_column_is_logged_and_ignored(conn, landing):
    header = HEADER + ["surge_multiplier"]
    write_csv(landing / "d1.csv", [trip() + [1.4]], header=header)
    pipeline.run(conn, landing)

    assert count(conn, "SELECT COUNT(*) FROM silver_trips") == 1
    assert count(conn, "SELECT detail FROM schema_events WHERE kind = 'unexpected_column'") == "surge_multiplier"


def test_quality_gate_blocks_a_bad_date_and_keeps_the_last_good_version(conn, landing):
    write_csv(landing / "d1.csv", [trip(), trip(fare=20)])
    pipeline.run(conn, landing)

    # A broken upstream release: most of the new rows for 2024-01-01 are invalid.
    write_csv(landing / "d1-late.csv", [trip(fare=-1, distance=d) for d in (1, 2, 3, 4)])
    s = pipeline.run(conn, landing, max_quarantine_rate=0.05)

    assert s.status == "blocked" and "2024-01-01" in s.blocked
    assert count(conn, "SELECT trips FROM gold_daily_zone WHERE pickup_date = '2024-01-01'") == 2
    assert count(conn, "SELECT COUNT(*) FROM pending_dates") == 1
    assert count(conn, "SELECT check_name FROM dq_failures") == "quarantine_rate"

    # It stays pending and is retried on every run until fixed or forced.
    assert "2024-01-01" in pipeline.run(conn, landing).blocked
    forced = pipeline.run(conn, landing, force=True)
    assert forced.status == "success"
    assert count(conn, "SELECT COUNT(*) FROM pending_dates") == 0
    assert count(conn, "SELECT quarantined_rows FROM date_stats") == 4
