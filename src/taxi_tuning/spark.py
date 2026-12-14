"""Creates the local SparkSession used by the pipeline, the benchmarks and the tests."""

from __future__ import annotations

from pyspark.sql import SparkSession

from taxi_tuning.config import Settings

# Settings that stay fixed for the whole session. Anything a benchmark variant changes
# (AQE, broadcast threshold, shuffle partitions) is a runtime SQL conf and is set per
# variant instead, so every variant starts from the same JVM.
BASE_CONF: dict[str, str] = {
    "spark.sql.session.timeZone": "UTC",
    "spark.ui.showConsoleProgress": "false",
    # Keep the Spark UI's history long enough to read metrics for every benchmark run.
    "spark.ui.retainedJobs": "5000",
    "spark.ui.retainedStages": "5000",
    "spark.sql.ui.retainedExecutions": "2000",
}


def build_spark(settings: Settings, app_name: str = "taxi-tuning") -> SparkSession:
    """Start (or reuse) a local-mode SparkSession configured from Settings."""
    settings.spark_tmp_dir.mkdir(parents=True, exist_ok=True)
    builder = (
        SparkSession.builder.appName(app_name)
        .master(settings.spark_master)
        .config("spark.driver.memory", settings.spark_driver_memory)
        .config("spark.local.dir", str(settings.spark_tmp_dir.resolve()))
    )
    for key, value in BASE_CONF.items():
        builder = builder.config(key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
