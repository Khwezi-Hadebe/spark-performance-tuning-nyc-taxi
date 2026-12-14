from pyspark.sql import SparkSession


def test_session_runs_locally_in_utc(spark: SparkSession) -> None:
    assert str(spark.sparkContext.master).startswith("local")
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
    assert spark.range(100).count() == 100
