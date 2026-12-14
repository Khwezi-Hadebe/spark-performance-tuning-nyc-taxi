"""Small hand-made trips in the raw TLC shape, so tests never need the real download."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from pyspark.sql import DataFrame, SparkSession

RAW_COLUMNS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "tip_amount",
    "tolls_amount",
    "congestion_surcharge",
    "Airport_fee",  # capitalised on purpose: some TLC months spell it this way
    "total_amount",
]


def raw_trip(**overrides: Any) -> dict[str, Any]:
    """A valid raw trip in January 2023; override any field to make it odd."""
    pickup = overrides.pop("pickup", datetime(2023, 1, 15, 8, 30))
    row: dict[str, Any] = {
        "VendorID": 2,
        "tpep_pickup_datetime": pickup,
        "tpep_dropoff_datetime": pickup + timedelta(minutes=20),
        "passenger_count": 1.0,  # a double, as in several real months
        "trip_distance": 3.2,
        "PULocationID": 161,
        "DOLocationID": 237,
        "payment_type": 1,
        "fare_amount": 18.0,
        "tip_amount": 4.0,
        "tolls_amount": 0.0,
        "congestion_surcharge": 2.5,
        "Airport_fee": 0.0,
        "total_amount": 26.5,
    }
    row.update(overrides)
    return row


def raw_trips_df(spark: SparkSession, rows: list[dict[str, Any]]) -> DataFrame:
    return spark.createDataFrame([tuple(r[c] for c in RAW_COLUMNS) for r in rows], RAW_COLUMNS)


ZONES = [
    (132, "Queens", "JFK Airport", "Airports"),
    (138, "Queens", "LaGuardia Airport", "Airports"),
    (161, "Manhattan", "Midtown Center", "Yellow Zone"),
    (237, "Manhattan", "Upper East Side South", "Yellow Zone"),
    (1, "EWR", "Newark Airport", "EWR"),
]


def write_zone_csv(path: Any) -> None:
    lines = ["LocationID,Borough,Zone,service_zone"]
    lines += [f'{zid},{borough},"{zone}",{service}' for zid, borough, zone, service in ZONES]
    path.write_text("\n".join(lines) + "\n")
