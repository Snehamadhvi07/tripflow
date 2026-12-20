"""Silver: validate, type and de-duplicate one pickup date of bronze rows."""

import hashlib
import sqlite3
from dataclasses import dataclass
from datetime import datetime

from tripflow import schema

MAX_DURATION_MIN = 6 * 60
MAX_DISTANCE_MILES = 200
VALID_ZONES = range(1, 266)  # NYC TLC taxi zones 1..265
VALID_PASSENGERS = range(0, 9)


class Invalid(Exception):
    """A row that cannot go to silver. The message is the quarantine reason."""


@dataclass
class DateStats:
    pickup_date: str
    bronze_rows: int = 0
    silver_rows: int = 0
    quarantined_rows: int = 0
    duplicate_rows: int = 0

    @property
    def quarantine_rate(self) -> float:
        return self.quarantined_rows / self.bronze_rows if self.bronze_rows else 0.0


def clean(row: sqlite3.Row) -> dict:
    """Turn one bronze row into a typed silver record, or raise Invalid(reason)."""
    pickup = _ts(row["pickup_ts"], "unparseable_pickup")
    dropoff = _ts(row["dropoff_ts"], "unparseable_dropoff")
    duration = (dropoff - pickup).total_seconds() / 60
    if duration <= 0:
        raise Invalid("non_positive_duration")
    if duration > MAX_DURATION_MIN:
        raise Invalid("duration_too_long")

    distance = _num(row["trip_distance"], float, "bad_distance")
    if not 0 <= distance <= MAX_DISTANCE_MILES:
        raise Invalid("bad_distance")
    fare = _num(row["fare_amount"], float, "bad_fare")
    if fare < 0:
        raise Invalid("negative_fare")

    pu = _num(row["pu_location_id"], int, "unknown_zone")
    do = _num(row["do_location_id"], int, "unknown_zone")
    if pu not in VALID_ZONES or do not in VALID_ZONES:
        raise Invalid("unknown_zone")

    passengers = _opt(row["passenger_count"], int, "bad_passenger_count")
    if passengers is not None and passengers not in VALID_PASSENGERS:
        raise Invalid("bad_passenger_count")

    return {
        "vendor_id": _opt(row["vendor_id"], int, "bad_vendor"),
        "pickup_ts": pickup.strftime(schema.TS_FORMAT),
        "dropoff_ts": dropoff.strftime(schema.TS_FORMAT),
        "duration_min": round(duration, 2),
        "passenger_count": passengers,
        "trip_distance": distance,
        "pu_location_id": pu,
        "do_location_id": do,
        "payment_type": _opt(row["payment_type"], int, "bad_payment_type"),
        "fare_amount": fare,
        "tip_amount": _opt(row["tip_amount"], float, "bad_tip"),
        "total_amount": _opt(row["total_amount"], float, "bad_total"),
    }


def trip_key(rec: dict) -> str:
    """The natural key of a trip. The same trip sent twice (or in two files) gets the same key."""
    parts = (
        rec["vendor_id"], rec["pickup_ts"], rec["dropoff_ts"], rec["pu_location_id"],
        rec["do_location_id"], rec["trip_distance"], rec["fare_amount"],
    )
    return hashlib.sha1("|".join(map(str, parts)).encode()).hexdigest()


def rebuild_date(conn: sqlite3.Connection, day: str) -> DateStats:
    """Replace silver and quarantine rows for one pickup date from all of its bronze rows.

    Must run inside a transaction. Rebuilding from scratch (instead of applying
    deltas) is what makes reruns, late rows and re-delivered files all safe:
    the result depends only on what is in bronze, never on what ran before.
    """
    stats = DateStats(day)
    conn.execute("DELETE FROM silver_trips WHERE pickup_date = ?", (day,))
    conn.execute("DELETE FROM quarantine WHERE pickup_date = ?", (day,))

    # Earliest-ingested copy wins, so the trip_key -> source row mapping is stable across rebuilds.
    rows = conn.execute(
        "SELECT * FROM bronze_trips WHERE pickup_date = ? ORDER BY ingested_at, source_file, row_num",
        (day,),
    )
    seen: set[str] = set()
    silver, quarantined = [], []
    for row in rows:
        stats.bronze_rows += 1
        try:
            rec = clean(row)
        except Invalid as e:
            quarantined.append((row["source_file"], row["row_num"], day, str(e)))
            continue
        key = trip_key(rec)
        if key in seen:
            stats.duplicate_rows += 1
            continue
        seen.add(key)
        silver.append({**rec, "trip_key": key, "pickup_date": day,
                       "source_file": row["source_file"], "row_num": row["row_num"]})

    if silver:
        cols = list(silver[0])
        conn.executemany(
            f"INSERT INTO silver_trips ({', '.join(cols)}) VALUES ({', '.join(':' + c for c in cols)})",
            silver,
        )
    conn.executemany("INSERT INTO quarantine VALUES (?, ?, ?, ?)", quarantined)
    stats.silver_rows = len(silver)
    stats.quarantined_rows = len(quarantined)
    return stats


def _ts(raw, reason):
    try:
        return datetime.strptime(raw or "", schema.TS_FORMAT)
    except ValueError:
        raise Invalid(reason) from None


def _num(raw, typ, reason):
    try:
        return typ(raw)
    except (TypeError, ValueError):
        raise Invalid(reason) from None


def _opt(raw, typ, reason):
    if raw is None:
        return None
    try:
        return typ(float(raw)) if typ is int else typ(raw)
    except ValueError:
        raise Invalid(reason) from None
