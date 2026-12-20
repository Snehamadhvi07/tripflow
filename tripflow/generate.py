"""Generate daily landing files in the NYC TLC yellow-taxi format, with realistic problems.

Each day's file contains:
  - that day's trips (rush hours are busier),
  - ~3% of trips are delivered a day late, in the next day's file,
  - ~1% exact duplicates in the same file, and some of yesterday's rows re-sent,
  - ~2% invalid rows: negative fares, dropoff before pickup, unknown zones,
    impossible passenger counts, garbage timestamps.
Optionally one day gets an extra, unexpected column (schema drift).
"""

import csv
import random
from datetime import date, datetime, timedelta
from pathlib import Path

from tripflow import schema

HEADER = list(schema.COLUMN_MAP)
HOUR_WEIGHTS = [2, 1, 1, 1, 1, 2, 4, 7, 9, 7, 6, 6, 6, 6, 6, 7, 8, 9, 9, 8, 6, 5, 4, 3]
BUSY_ZONES = [132, 138, 161, 162, 230, 236, 237, 186, 170, 48, 68, 79, 234, 142, 239]


def _trip(rng: random.Random, day: date) -> list:
    hour = rng.choices(range(24), weights=HOUR_WEIGHTS)[0]
    pickup = datetime(day.year, day.month, day.day, hour, rng.randrange(60), rng.randrange(60))
    distance = round(min(rng.lognormvariate(0.6, 0.8), 40), 2)
    speed_mph = rng.uniform(6, 25)
    minutes = max(2.0, distance / speed_mph * 60 + rng.uniform(0, 6))
    dropoff = pickup + timedelta(minutes=minutes)
    fare = round(3.0 + 2.5 * distance + 0.5 * minutes, 2)
    payment = rng.choices([1, 2], weights=[75, 25])[0]
    tip = round(fare * rng.uniform(0.1, 0.25), 2) if payment == 1 else 0.0
    pu = rng.choice(BUSY_ZONES) if rng.random() < 0.6 else rng.randint(1, 265)
    return [
        rng.choice([1, 2]),
        pickup.strftime(schema.TS_FORMAT),
        dropoff.strftime(schema.TS_FORMAT),
        rng.choices([1, 2, 3, 4], weights=[70, 18, 7, 5])[0],
        distance,
        pu,
        rng.randint(1, 265),
        payment,
        fare,
        tip,
        round(fare + tip + 3.5, 2),
    ]


def _corrupt(rng: random.Random, row: list) -> list:
    row = list(row)
    kind = rng.randrange(6)
    if kind == 0:
        row[8] = -abs(row[8])                       # negative fare
    elif kind == 1:
        row[1], row[2] = row[2], row[1]             # dropoff before pickup
    elif kind == 2:
        row[5] = rng.choice([0, 264 + rng.randint(2, 999)])  # unknown zone
    elif kind == 3:
        row[3] = rng.choice([9, 12, 99])            # impossible passenger count
    elif kind == 4:
        row[1] = rng.choice(["N/A", "2024-13-45 25:00:00", ""])  # garbage timestamp
    else:
        row[4] = -1.0                               # negative distance
    return row


def generate(out_dir: Path, days: int = 7, start: date = date(2024, 1, 1), trips_per_day: int = 2000,
             seed: int = 7, drift_day: int | None = None) -> list[Path]:
    rng = random.Random(seed)
    out_dir.mkdir(parents=True, exist_ok=True)

    per_day = []
    for i in range(days):
        day = start + timedelta(days=i)
        rows = [_trip(rng, day) for _ in range(trips_per_day)]
        rows = [_corrupt(rng, r) if rng.random() < 0.02 else r for r in rows]
        per_day.append(rows)

    files = []
    carry_late: list[list] = []
    for i, rows in enumerate(per_day):
        day = start + timedelta(days=i)
        on_time, late = [], []
        for r in rows:
            (late if i + 1 < days and rng.random() < 0.03 else on_time).append(r)
        out = carry_late + on_time
        out += rng.sample(out, k=len(out) // 100)                      # duplicates within the file
        if i > 0:
            out += rng.sample(per_day[i - 1], k=len(per_day[i - 1]) // 200)  # yesterday's rows re-sent
        rng.shuffle(out)
        carry_late = late

        header = list(HEADER)
        if drift_day is not None and i == drift_day:
            header.append("airport_fee_v2")
            out = [r + [round(rng.uniform(0, 1.75), 2)] for r in out]

        path = out_dir / f"yellow_tripdata_{day.isoformat()}.csv"
        with path.open("w", newline="") as f:
            w = csv.writer(f)
            w.writerow(header)
            w.writerows(out)
        files.append(path)
    return files
