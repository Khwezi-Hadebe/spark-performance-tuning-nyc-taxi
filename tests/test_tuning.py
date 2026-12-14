import pytest
from pyspark.sql import SparkSession

from taxi_tuning.tuning import SALT_COLUMN, salt_for_row, salted_join


def test_salted_join_matches_a_plain_join(spark: SparkSession) -> None:
    large = spark.createDataFrame([(k, i) for i in range(300) for k in (1, 1, 1, 2, 3)], ["k", "v"])
    small = spark.createDataFrame([(1, "a"), (2, "b"), (4, "unused")], ["k", "label"])

    plain = large.join(small, "k")
    salted = salted_join(large, small, "k", buckets=8)

    assert SALT_COLUMN not in salted.columns
    assert sorted(salted.collect()) == sorted(plain.collect())


def test_salt_spreads_a_hot_key_over_several_buckets(spark: SparkSession) -> None:
    hot = spark.createDataFrame([(1, i) for i in range(500)], ["k", "v"])
    salts = {r.s for r in hot.select(salt_for_row(["k", "v"], 8).alias("s")).collect()}
    assert salts == set(range(8))


def test_salted_join_needs_at_least_two_buckets(spark: SparkSession) -> None:
    df = spark.createDataFrame([(1,)], ["k"])
    with pytest.raises(ValueError):
        salted_join(df, df, "k", buckets=1)
