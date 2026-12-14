"""The business questions being benchmarked, written once as plain DataFrame functions.

Each function answers one question. The tuning variants in scenarios.py call these with
different strategies (broadcast or not, salted or not, which layout) so the answer stays
the same and only the execution changes.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from taxi_tuning.schema import fare_per_mile
from taxi_tuning.tuning import salted_join


def borough_flows(trips: DataFrame, zones: DataFrame, *, broadcast_zones: bool) -> DataFrame:
    """Trips, revenue and average fare for every pickup borough to dropoff borough pair.

    Joins the trip fact to the zone lookup twice (pickup and dropoff). The lookup has
    265 rows, so this is the textbook case for a broadcast join.
    """
    zone_side = F.broadcast(zones) if broadcast_zones else zones
    pickup = zone_side.select(
        F.col("zone_id").alias("pickup_zone_id"), F.col("borough").alias("pickup_borough")
    )
    dropoff = zone_side.select(
        F.col("zone_id").alias("dropoff_zone_id"), F.col("borough").alias("dropoff_borough")
    )
    return (
        trips.join(pickup, "pickup_zone_id")
        .join(dropoff, "dropoff_zone_id")
        .groupBy("pickup_borough", "dropoff_borough")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.sum("total_amount"), 2).alias("revenue"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
        )
    )


def fare_outliers_by_zone(
    trips: DataFrame, baselines: DataFrame, *, salt_buckets: int = 0
) -> DataFrame:
    """Per pickup zone, how many trips charged more than 3x that zone's typical fare.

    `baselines` is the zone feature table written by the ingest step. Every trip is
    joined to its zone's baseline on pickup_zone_id. A handful of zones (JFK, Midtown,
    the Upper East Side) carry a large share of all trips, so in a shuffle join the
    tasks holding those zones do far more work than the rest. That is the skew this
    scenario is about. With salt_buckets > 0 the join is salted.
    """
    if salt_buckets > 0:
        enriched = salted_join(trips, baselines, "pickup_zone_id", salt_buckets)
    else:
        enriched = trips.join(baselines, "pickup_zone_id")

    return enriched.groupBy("pickup_zone_id").agg(
        F.count("*").alias("trips"),
        F.sum((F.col("fare_amount") > 3 * F.col("zone_avg_fare")).cast("int")).alias(
            "fare_outliers"
        ),
        F.round(
            F.avg(F.try_divide(fare_per_mile(), F.col("zone_fare_per_mile"))),
            4,
        ).alias("avg_price_index"),
    )


def revenue_by_payment_type(
    trips: DataFrame,
    payment_types: DataFrame,
    *,
    salt_buckets: int = 0,
    broadcast_lookup: bool = False,
) -> DataFrame:
    """Trips, revenue and average tip per payment method.

    About 78% of trips are paid by credit card, so in a shuffle join on payment_type
    one task gets most of the rows while the other cores sit idle. This is extreme,
    single-key skew, unlike the many medium-hot keys in fare_outliers_by_zone.
    """
    if broadcast_lookup:
        enriched = trips.join(F.broadcast(payment_types), "payment_type")
    elif salt_buckets > 0:
        enriched = salted_join(trips, payment_types, "payment_type", salt_buckets)
    else:
        enriched = trips.join(payment_types, "payment_type")

    return enriched.groupBy("payment_name").agg(
        F.count("*").alias("trips"),
        F.round(F.sum("total_amount"), 2).alias("revenue"),
        F.round(F.avg("tip_amount"), 4).alias("avg_tip"),
    )


def daily_summary(trips: DataFrame, year: int, month: int) -> DataFrame:
    """Daily trips, revenue and average tip rate for one month.

    Filters on pickup_year / pickup_month. On the month-partitioned layout Spark can
    skip every other month's files; on the flat layout it has to look at all of them.
    """
    month_trips = trips.where((F.col("pickup_year") == year) & (F.col("pickup_month") == month))
    return (
        month_trips.groupBy(F.to_date("pickup_at").alias("pickup_date"))
        .agg(
            F.count("*").alias("trips"),
            F.round(F.sum("total_amount"), 2).alias("revenue"),
            F.round(F.avg(F.try_divide("tip_amount", "total_amount")), 4).alias("avg_tip_rate"),
        )
        .orderBy("pickup_date")
    )


def busiest_hours_by_zone(trips: DataFrame, top_n: int = 3) -> DataFrame:
    """The top_n busiest pickup hours of the week for every zone.

    Two shuffles (aggregate, then rank within each zone) over a modest number of
    groups: the shape of query where the default 200 shuffle partitions is far too many.
    """
    hourly = trips.groupBy(
        "pickup_zone_id",
        F.dayofweek("pickup_at").alias("day_of_week"),
        F.hour("pickup_at").alias("hour"),
    ).agg(F.count("*").alias("trips"))

    by_zone = Window.partitionBy("pickup_zone_id").orderBy(F.desc("trips"), "day_of_week", "hour")
    rank_window = F.row_number().over(by_zone)
    return hourly.withColumn("rank", rank_window).where(F.col("rank") <= top_n)
