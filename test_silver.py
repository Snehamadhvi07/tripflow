import pytest
from conftest import HEADER, trip

from tripflow import schema, silver


def row(values):
    return dict(zip(schema.COLUMN_MAP.values(), map(lambda v: None if v is None else str(v), values)))


def test_clean_types_a_valid_row():
    rec = silver.clean(row(trip()))
    assert rec["fare_amount"] == 12.5
    assert rec["pu_location_id"] == 132
    assert rec["duration_min"] == 20.0


@pytest.mark.parametrize("kwargs, reason", [
    ({"fare": -0.01}, "negative_fare"),
    ({"dropoff": "2024-01-01 08:00:00"}, "non_positive_duration"),
    ({"dropoff": "2024-01-01 14:00:01"}, "duration_too_long"),
    ({"distance": 201}, "bad_distance"),
    ({"pu": 266}, "unknown_zone"),
    ({"do": 0}, "unknown_zone"),
    ({"passengers": 9}, "bad_passenger_count"),
    ({"dropoff": "yesterday"}, "unparseable_dropoff"),
])
def test_clean_rejects_with_reason(kwargs, reason):
    with pytest.raises(silver.Invalid, match=reason):
        silver.clean(row(trip(**kwargs)))


def test_optional_columns_may_be_missing():
    values = trip()
    values[HEADER.index("passenger_count")] = None
    values[HEADER.index("tip_amount")] = None
    rec = silver.clean(row(values))
    assert rec["passenger_count"] is None and rec["tip_amount"] is None


def test_trip_key_ignores_columns_outside_the_natural_key():
    a = silver.clean(row(trip()))
    b = dict(a, tip_amount=99.0, passenger_count=3)
    assert silver.trip_key(a) == silver.trip_key(b)
    assert silver.trip_key(a) != silver.trip_key(dict(a, fare_amount=12.6))
