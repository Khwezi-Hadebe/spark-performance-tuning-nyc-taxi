"""Shared fixtures. One small local SparkSession is reused across the whole test run."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import datetime

import pytest
from pyspark.sql import SparkSession

from taxi_tuning.config import Settings, YearMonth
from taxi_tuning.ingest import (
    add_partition_columns,
    write_flat,
    write_partitioned,
    zone_fare_baselines,
)
from taxi_tuning.scenarios import BenchmarkData
from taxi_tuning.schema import normalise_trips
from taxi_tuning.spark import build_spark
from tests.factories import raw_trip, raw_trips_df, write_zone_csv


@pytest.fixture(scope="session")
def test_settings(tmp_path_factory: pytest.TempPathFactory) -> Settings:
    return Settings(
        data_dir=tmp_path_factory.mktemp("data"),
        months=[YearMonth(2023, 1), YearMonth(2023, 2)],
        spark_master="local[2]",
        spark_driver_memory="1g",
        bench_repeats=1,
    )


@pytest.fixture(scope="session")
def spark(test_settings: Settings) -> Iterator[SparkSession]:
    session = build_spark(test_settings, app_name="taxi-tuning-tests")
    # Tiny test data does not need 200 shuffle partitions.
    session.conf.set("spark.sql.shuffle.partitions", "4")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def benchmark_data(spark: SparkSession, test_settings: Settings) -> BenchmarkData:
    """Skewed synthetic trips over two months, written in both layouts like the real ones."""
    zone_cycle = [132] * 6 + [161] * 2 + [138, 237]  # 60% of pickups at JFK: deliberate skew
    rows = []
    for i in range(400):
        month = 1 + i % 2
        rows.append(
            raw_trip(
                pickup=datetime(2023, month, 1 + i % 28, i % 24, i % 60),
                PULocationID=zone_cycle[i % len(zone_cycle)],
                DOLocationID=[1, 132, 161, 237][i % 4],
                fare_amount=float(5 + (i * 7) % 90),
                trip_distance=float(1 + i % 20),
                tip_amount=float(i % 9),
                total_amount=float(10 + (i * 7) % 90),
            )
        )
    trips = add_partition_columns(normalise_trips(raw_trips_df(spark, rows)))

    settings = test_settings
    settings.raw_dir.mkdir(parents=True, exist_ok=True)
    write_zone_csv(settings.zone_lookup_path)
    write_flat(trips, settings.flat_trips_path)
    write_partitioned(trips, settings.partitioned_trips_path)
    zone_fare_baselines(trips).write.mode("overwrite").parquet(str(settings.zone_baselines_path))

    return BenchmarkData(
        spark=spark,
        flat_trips_path=settings.flat_trips_path,
        partitioned_trips_path=settings.partitioned_trips_path,
        zone_lookup_path=settings.zone_lookup_path,
        zone_baselines_path=settings.zone_baselines_path,
        probe_year=2023,
        probe_month=2,
    )
