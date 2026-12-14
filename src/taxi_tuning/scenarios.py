"""The four tuning scenarios: one question each, answered several ways.

The first variant of every scenario is the baseline ("before"). Every variant of a
scenario must return the same rows; tests check that on small data.

On Spark configuration: Spark 4 already turns AQE on and broadcasts tables under 10 MB
by default. To measure what each feature is worth, some baselines switch those off.
That is not a straw man: it is how Spark 2.x behaves, and how clusters behave after
someone sets autoBroadcastJoinThreshold to -1 to stop an out-of-memory error.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from taxi_tuning.queries import (
    borough_flows,
    busiest_hours_by_zone,
    daily_summary,
    fare_outliers_by_zone,
    revenue_by_payment_type,
)
from taxi_tuning.schema import payment_types, read_zones

# Every key a variant may change, with the value Spark 4 uses out of the box. The
# harness resets all of them before each variant so no setting leaks between runs.
SPARK_DEFAULTS: dict[str, str] = {
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.sql.adaptive.skewJoin.enabled": "true",
    "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "5.0",
    "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "256MB",
    "spark.sql.autoBroadcastJoinThreshold": "10MB",
    "spark.sql.adaptive.autoBroadcastJoinThreshold": "10MB",
    "spark.sql.shuffle.partitions": "200",
}

AQE_OFF = {"spark.sql.adaptive.enabled": "false"}
NO_AUTO_BROADCAST = {
    "spark.sql.autoBroadcastJoinThreshold": "-1",
    "spark.sql.adaptive.autoBroadcastJoinThreshold": "-1",
}
# The default 256 MB threshold is sized for clusters. On one laptop the hottest join
# partition is tens of MB, so AQE would never call it skewed. 16 MB lets AQE act at
# this scale while the 5x-the-median factor still decides what counts as skew.
AQE_SKEW_AT_LAPTOP_SCALE = {"spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "16MB"}
SALT_BUCKETS = 16
HAND_TUNED_SHUFFLE_PARTITIONS = "16"


@dataclass(frozen=True)
class BenchmarkData:
    """Where the benchmark inputs live, plus readers for them."""

    spark: SparkSession
    flat_trips_path: Path
    partitioned_trips_path: Path
    zone_lookup_path: Path
    zone_baselines_path: Path
    probe_year: int
    probe_month: int

    def flat_trips(self) -> DataFrame:
        return self.spark.read.parquet(str(self.flat_trips_path))

    def partitioned_trips(self) -> DataFrame:
        return self.spark.read.parquet(str(self.partitioned_trips_path))

    def zones(self) -> DataFrame:
        return read_zones(self.spark, self.zone_lookup_path)

    def zone_baselines(self) -> DataFrame:
        return self.spark.read.parquet(str(self.zone_baselines_path))

    def payment_types(self) -> DataFrame:
        return payment_types(self.spark)


QueryBuilder = Callable[[BenchmarkData], DataFrame]


@dataclass(frozen=True)
class Variant:
    name: str
    description: str
    build: QueryBuilder
    conf: Mapping[str, str] = field(default_factory=dict)

    def effective_conf(self) -> dict[str, str]:
        """Spark defaults with this variant's overrides applied."""
        return {**SPARK_DEFAULTS, **self.conf}


@dataclass(frozen=True)
class Scenario:
    key: str
    title: str
    question: str
    variants: tuple[Variant, ...]

    @property
    def baseline(self) -> Variant:
        return self.variants[0]


def _borough_flows(broadcast: bool) -> QueryBuilder:
    return lambda d: borough_flows(d.flat_trips(), d.zones(), broadcast_zones=broadcast)


def _fare_outliers(salt_buckets: int) -> QueryBuilder:
    return lambda d: fare_outliers_by_zone(
        d.flat_trips(), d.zone_baselines(), salt_buckets=salt_buckets
    )


def _payment_revenue(salt_buckets: int = 0, broadcast: bool = False) -> QueryBuilder:
    return lambda d: revenue_by_payment_type(
        d.flat_trips(), d.payment_types(), salt_buckets=salt_buckets, broadcast_lookup=broadcast
    )


def _daily_summary(partitioned: bool) -> QueryBuilder:
    def build(d: BenchmarkData) -> DataFrame:
        trips = d.partitioned_trips() if partitioned else d.flat_trips()
        return daily_summary(trips, d.probe_year, d.probe_month)

    return build


def _busiest_hours(d: BenchmarkData) -> DataFrame:
    return busiest_hours_by_zone(d.flat_trips())


BROADCAST_JOIN = Scenario(
    key="broadcast_join",
    title="Broadcast join",
    question="Trips and revenue for every pickup borough to dropoff borough pair.",
    variants=(
        Variant(
            "sort_merge_join",
            "Sort-merge join: both sides shuffled (AQE and auto-broadcast off)",
            _borough_flows(broadcast=False),
            {**AQE_OFF, **NO_AUTO_BROADCAST},
        ),
        Variant(
            "broadcast_hint",
            "broadcast() hint on the zone lookup (AQE and auto-broadcast still off)",
            _borough_flows(broadcast=True),
            {**AQE_OFF, **NO_AUTO_BROADCAST},
        ),
        Variant(
            "spark_defaults",
            "No hint, Spark 4 defaults: the planner broadcasts the lookup by itself",
            _borough_flows(broadcast=False),
        ),
    ),
)

SKEWED_JOIN = Scenario(
    key="skewed_join",
    title="Skewed join: busy zones",
    question="Per pickup zone, trips charged more than 3x the zone's typical fare.",
    variants=(
        Variant(
            "shuffle_join",
            "Plain shuffle join on a skewed key (AQE off, broadcast off)",
            _fare_outliers(salt_buckets=0),
            {**AQE_OFF, **NO_AUTO_BROADCAST},
        ),
        Variant(
            "salted_join",
            f"Key salted into {SALT_BUCKETS} buckets (AQE off, broadcast off)",
            _fare_outliers(salt_buckets=SALT_BUCKETS),
            {**AQE_OFF, **NO_AUTO_BROADCAST},
        ),
        Variant(
            "aqe_skew_join",
            "AQE skew-join splitting, no code change (broadcast off)",
            _fare_outliers(salt_buckets=0),
            {**NO_AUTO_BROADCAST, **AQE_SKEW_AT_LAPTOP_SCALE},
        ),
    ),
)

DOMINANT_KEY_SKEW = Scenario(
    key="dominant_key_skew",
    title="Skewed join: one dominant key",
    question="Trips, revenue and average tip per payment method.",
    variants=(
        Variant(
            "shuffle_join",
            "Plain shuffle join: about 78% of rows share one key (AQE off, broadcast off)",
            _payment_revenue(),
            {**AQE_OFF, **NO_AUTO_BROADCAST},
        ),
        Variant(
            "salted_join",
            f"Key salted into {SALT_BUCKETS} buckets (AQE off, broadcast off)",
            _payment_revenue(salt_buckets=SALT_BUCKETS),
            {**AQE_OFF, **NO_AUTO_BROADCAST},
        ),
        Variant(
            "aqe_skew_join",
            "AQE skew-join splitting, no code change (broadcast off)",
            _payment_revenue(),
            {**NO_AUTO_BROADCAST, **AQE_SKEW_AT_LAPTOP_SCALE},
        ),
        Variant(
            "broadcast_hint",
            "broadcast() the 7-row lookup: no shuffle of trips at all (AQE off)",
            _payment_revenue(broadcast=True),
            {**AQE_OFF, **NO_AUTO_BROADCAST},
        ),
    ),
)

PARTITION_PRUNING = Scenario(
    key="partition_pruning",
    title="Partitioning and pruning",
    question="Daily trips, revenue and tip rate for a single month.",
    variants=(
        Variant(
            "flat_layout",
            "Flat Parquet: every file is opened, row groups filtered by min/max stats",
            _daily_summary(partitioned=False),
        ),
        Variant(
            "month_partitions",
            "Partitioned by pickup_year/pickup_month: other months are never read",
            _daily_summary(partitioned=True),
        ),
    ),
)

SHUFFLE_PARTITIONS = Scenario(
    key="aqe_coalesce",
    title="Shuffle partitions and AQE coalescing",
    question="The three busiest hours of the week for every pickup zone.",
    variants=(
        Variant(
            "default_200_partitions",
            "200 shuffle partitions, most of them nearly empty (AQE off)",
            _busiest_hours,
            AQE_OFF,
        ),
        Variant(
            "hand_tuned_partitions",
            f"shuffle.partitions set by hand to {HAND_TUNED_SHUFFLE_PARTITIONS} (AQE off)",
            _busiest_hours,
            {**AQE_OFF, "spark.sql.shuffle.partitions": HAND_TUNED_SHUFFLE_PARTITIONS},
        ),
        Variant(
            "aqe_coalesce",
            "AQE on: starts at 200 and merges small partitions after each shuffle",
            _busiest_hours,
        ),
    ),
)

SCENARIOS: tuple[Scenario, ...] = (
    BROADCAST_JOIN,
    SKEWED_JOIN,
    DOMINANT_KEY_SKEW,
    PARTITION_PRUNING,
    SHUFFLE_PARTITIONS,
)


def get_scenarios(keys: list[str] | None = None) -> list[Scenario]:
    """All scenarios, or just the ones named (in the order given)."""
    if not keys:
        return list(SCENARIOS)
    by_key = {s.key: s for s in SCENARIOS}
    unknown = [k for k in keys if k not in by_key]
    if unknown:
        raise KeyError(f"unknown scenario(s): {', '.join(unknown)}; choose from {list(by_key)}")
    return [by_key[k] for k in keys]
