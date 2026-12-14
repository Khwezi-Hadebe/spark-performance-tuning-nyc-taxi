"""Hand-written tuning techniques that Spark does not apply for you.

Right now that is one technique: salting a skewed join key.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

SALT_COLUMN = "_salt"


def salt_for_row(columns: list[str], buckets: int) -> Column:
    """A deterministic salt in [0, buckets) derived from the row's own values.

    A hash is used instead of rand() so that a retried task gets the same salt and
    the join stays correct if Spark re-runs part of the stage.
    """
    return F.pmod(F.xxhash64(*columns), F.lit(buckets)).cast("int")


def salted_join(large: DataFrame, small: DataFrame, key: str, buckets: int) -> DataFrame:
    """Inner join `large` to `small` on `key`, spreading each hot key over `buckets` tasks.

    Each large-side row gets a salt from 0 to buckets - 1. The small side is copied
    once per salt value, so every (key, salt) pair still finds its match. A key that
    used to land on one task now lands on up to `buckets` tasks. The price is a
    `buckets` times bigger small side, which is why this suits a small or medium
    dimension and a modest bucket count.
    """
    if buckets < 2:
        raise ValueError("salting needs at least 2 buckets")

    salted_large = large.withColumn(SALT_COLUMN, salt_for_row(large.columns, buckets))
    salts = large.sparkSession.range(buckets).select(F.col("id").cast("int").alias(SALT_COLUMN))
    exploded_small = small.crossJoin(salts)
    return salted_large.join(exploded_small, [key, SALT_COLUMN]).drop(SALT_COLUMN)
