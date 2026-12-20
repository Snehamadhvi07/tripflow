import csv
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tripflow import db, schema  # noqa: E402

HEADER = list(schema.COLUMN_MAP)


def trip(pickup="2024-01-01 08:00:00", dropoff="2024-01-01 08:20:00", fare=12.5, distance=2.1,
         pu=132, do=236, passengers=1, vendor=1):
    return [vendor, pickup, dropoff, passengers, distance, pu, do, 1, fare, 2.0, 18.0]


def write_csv(path: Path, rows, header=None):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(header or HEADER)
        w.writerows(rows)
    return path


@pytest.fixture
def landing(tmp_path):
    return tmp_path / "landing"


@pytest.fixture
def conn(tmp_path):
    c = db.connect(str(tmp_path / "warehouse.db"))
    yield c
    c.close()


def count(conn, sql, *args):
    return conn.execute(sql, args).fetchone()[0]
