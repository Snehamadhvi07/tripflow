"""The contract for incoming files: which columns must exist and what they are called internally."""

# Source column name (NYC TLC yellow taxi format) -> warehouse column name.
COLUMN_MAP = {
    "VendorID": "vendor_id",
    "tpep_pickup_datetime": "pickup_ts",
    "tpep_dropoff_datetime": "dropoff_ts",
    "passenger_count": "passenger_count",
    "trip_distance": "trip_distance",
    "PULocationID": "pu_location_id",
    "DOLocationID": "do_location_id",
    "payment_type": "payment_type",
    "fare_amount": "fare_amount",
    "tip_amount": "tip_amount",
    "total_amount": "total_amount",
}

# A file without any of these is rejected as a whole: nothing useful can be built from it.
REQUIRED = {
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "trip_distance",
    "fare_amount",
}

TS_FORMAT = "%Y-%m-%d %H:%M:%S"


def check_header(header: list[str]) -> tuple[list[str], list[str]]:
    """Return (missing required columns, unexpected columns), both sorted."""
    cols = set(header)
    missing = sorted(REQUIRED - cols)
    unexpected = sorted(cols - set(COLUMN_MAP))
    return missing, unexpected
