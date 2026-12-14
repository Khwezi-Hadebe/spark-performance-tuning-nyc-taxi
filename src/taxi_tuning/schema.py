"""The one trip schema every downstream step relies on, and readers that produce it.

TLC files drift over the years: column types change (passenger_count is a double in
some months and a long in others), and `airport_fee` is sometimes `Airport_fee`.
Reading each month on its own and casting it to this schema keeps that mess here.
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DataType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# (source column in the TLC file, our column name, our type)
TRIP_COLUMNS: list[tuple[str, str, DataType]] = [
    ("VendorID", "vendor_id", IntegerType()),
    ("tpep_pickup_datetime", "pickup_at", TimestampType()),
    ("tpep_dropoff_datetime", "dropoff_at", TimestampType()),
    ("passenger_count", "passenger_count", IntegerType()),
    ("trip_distance", "trip_distance_miles", DoubleType()),
    ("PULocationID", "pickup_zone_id", IntegerType()),
    ("DOLocationID", "dropoff_zone_id", IntegerType()),
    ("payment_type", "payment_type", IntegerType()),
    ("fare_amount", "fare_amount", DoubleType()),
    ("tip_amount", "tip_amount", DoubleType()),
    ("tolls_amount", "tolls_amount", DoubleType()),
    ("congestion_surcharge", "congestion_surcharge", DoubleType()),
    ("airport_fee", "airport_fee", DoubleType()),
    ("total_amount", "total_amount", DoubleType()),
]

ZONE_SCHEMA = StructType(
    [
        StructField("zone_id", IntegerType(), nullable=False),
        StructField("borough", StringType()),
        StructField("zone", StringType()),
        StructField("service_zone", StringType()),
    ]
)


def _source_column(df: DataFrame, name: str) -> Column:
    """Find a column case-insensitively; return a typed null if the month lacks it."""
    for existing in df.columns:
        if existing.lower() == name.lower():
            return F.col(f"`{existing}`")
    return F.lit(None)


def normalise_trips(raw: DataFrame) -> DataFrame:
    """Rename and cast a raw TLC month to the canonical trip schema.

    try_cast turns a value that cannot be cast (NaN to int, say) into null instead of
    failing the whole job, and the cleaning step then decides what to keep.
    """
    return raw.select(
        *[
            _source_column(raw, source).try_cast(dtype).alias(target)
            for source, target, dtype in TRIP_COLUMNS
        ]
    )


# Payment type codes from the TLC yellow trip data dictionary.
PAYMENT_TYPES: list[tuple[int, str]] = [
    (0, "Flex fare"),
    (1, "Credit card"),
    (2, "Cash"),
    (3, "No charge"),
    (4, "Dispute"),
    (5, "Unknown"),
    (6, "Voided trip"),
]


def payment_types(spark: SparkSession) -> DataFrame:
    """The payment type lookup as a small DataFrame (payment_type, payment_name)."""
    return spark.createDataFrame(PAYMENT_TYPES, "payment_type int, payment_name string")


def fare_per_mile() -> Column:
    """Fare divided by distance. Null (not an error) when the distance is zero.

    Spark 4 runs in ANSI mode, where x / 0 raises; try_divide returns null instead.
    """
    return F.try_divide("fare_amount", "trip_distance_miles")


def read_zones(spark: SparkSession, path: Path) -> DataFrame:
    """Read the 265-row taxi zone lookup (LocationID, Borough, Zone, service_zone)."""
    raw = spark.read.csv(str(path), header=True)
    return raw.select(
        *[
            F.col(f"`{source}`").cast(target.dataType).alias(target.name)
            for source, target in zip(raw.columns, ZONE_SCHEMA.fields, strict=True)
        ]
    )
