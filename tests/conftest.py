"""Shared fixtures. One small local SparkSession is reused across the whole test run."""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

from taxi_tuning.config import Settings, YearMonth
from taxi_tuning.spark import build_spark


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
