"""Turns the raw monthly TLC files into the tables the benchmarks read.

- trips_flat:          plain Parquet, no partitioning. This is the "before" layout most
                       ad hoc data lakes end up with.
- trips_by_month:      Parquet partitioned by pickup_year / pickup_month, one file per
                       month. This is the "after" layout that lets Spark skip months.
- zone_fare_baselines: a small feature table, one row per pickup zone, with the
                       typical fare from that zone. The skewed-join scenario joins to it.

Both trip layouts hold identical rows, so any timing difference between them comes
from the layout alone.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from functools import reduce
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from taxi_tuning.config import Settings, YearMonth
from taxi_tuning.download import trip_file_name
from taxi_tuning.schema import fare_per_mile, normalise_trips

PARTITION_COLUMNS = ["pickup_year", "pickup_month"]

# Plausibility limits. TLC data has meter errors, test rows and typos; these bounds
# drop the obviously broken rows without trying to be clever about the rest.
MAX_TRIP_MILES = 200.0
MAX_TOTAL_AMOUNT = 2_000.0
MAX_TRIP_HOURS = 6
VALID_ZONE_IDS = (1, 265)


@dataclass(frozen=True)
class IngestSummary:
    months: int
    rows: int


def month_bounds(month: YearMonth) -> tuple[datetime, datetime]:
    """[start, end) of a calendar month, used to drop rows filed in the wrong month."""
    nxt = month.next()
    return datetime(month.year, month.month, 1), datetime(nxt.year, nxt.month, 1)


def clean_trips(trips: DataFrame, month: YearMonth) -> DataFrame:
    """Keep trips that start in the file's month and look physically plausible."""
    start, end = month_bounds(month)
    duration_seconds = F.col("dropoff_at").cast("long") - F.col("pickup_at").cast("long")
    low_zone, high_zone = VALID_ZONE_IDS
    return trips.where(
        (F.col("pickup_at") >= F.lit(start))
        & (F.col("pickup_at") < F.lit(end))
        & (duration_seconds > 0)
        & (duration_seconds <= MAX_TRIP_HOURS * 3600)
        & (F.col("trip_distance_miles") > 0)
        & (F.col("trip_distance_miles") <= MAX_TRIP_MILES)
        & F.col("total_amount").between(0, MAX_TOTAL_AMOUNT)
        & F.col("pickup_zone_id").between(low_zone, high_zone)
        & F.col("dropoff_zone_id").between(low_zone, high_zone)
    )


def add_partition_columns(trips: DataFrame) -> DataFrame:
    return trips.withColumn("pickup_year", F.year("pickup_at")).withColumn(
        "pickup_month", F.month("pickup_at")
    )


def read_month(spark: SparkSession, raw_dir: Path, month: YearMonth) -> DataFrame:
    """Read, normalise and clean one monthly TLC file."""
    raw = spark.read.parquet(str(raw_dir / trip_file_name(month)))
    return add_partition_columns(clean_trips(normalise_trips(raw), month))


def read_all_months(spark: SparkSession, raw_dir: Path, months: list[YearMonth]) -> DataFrame:
    """Union every month. Each month is read separately because their schemas differ."""
    frames = [read_month(spark, raw_dir, month) for month in months]
    return reduce(DataFrame.unionByName, frames)


def write_flat(trips: DataFrame, path: Path) -> None:
    trips.write.mode("overwrite").parquet(str(path))


def write_partitioned(trips: DataFrame, path: Path) -> None:
    # repartition on the partition columns first so each month lands in one file,
    # instead of every task writing a small file into every month directory.
    (
        trips.repartition(*PARTITION_COLUMNS)
        .write.mode("overwrite")
        .partitionBy(*PARTITION_COLUMNS)
        .parquet(str(path))
    )


def zone_fare_baselines(trips: DataFrame) -> DataFrame:
    """One row per pickup zone: the average fare and average fare per mile from it."""
    return trips.groupBy("pickup_zone_id").agg(
        F.avg("fare_amount").alias("zone_avg_fare"),
        F.avg(fare_per_mile()).alias("zone_fare_per_mile"),
    )


def run_ingest(spark: SparkSession, settings: Settings) -> IngestSummary:
    """Build both layouts from the downloaded files and report the row count."""
    missing = [m for m in settings.months if not (settings.raw_dir / trip_file_name(m)).exists()]
    if missing:
        names = ", ".join(str(m) for m in missing)
        raise FileNotFoundError(f"missing raw files for {names}; run `make download` first")

    trips = read_all_months(spark, settings.raw_dir, settings.months)
    write_flat(trips, settings.flat_trips_path)
    # Re-read the flat copy rather than recomputing the cleaning from raw files.
    flat = spark.read.parquet(str(settings.flat_trips_path))
    write_partitioned(flat, settings.partitioned_trips_path)
    zone_fare_baselines(flat).coalesce(1).write.mode("overwrite").parquet(
        str(settings.zone_baselines_path)
    )
    return IngestSummary(months=len(settings.months), rows=flat.count())
