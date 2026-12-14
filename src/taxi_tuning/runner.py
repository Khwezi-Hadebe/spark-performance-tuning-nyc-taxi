"""The benchmark harness: runs every variant of every scenario the same way.

For each variant: apply its Spark settings, run it once untimed (to warm the JVM and
the OS file cache), then run it `repeats` times and keep the median wall-clock time.
Each timed run is tagged with a Spark job group so its stage metrics can be read back.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import platform
import statistics
import time
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pyspark.sql import Row, SparkSession

from taxi_tuning.config import Settings
from taxi_tuning.metrics import RunMetrics, StageMetricsClient
from taxi_tuning.plans import executed_plan_text, join_strategies, uses_skew_join
from taxi_tuning.scenarios import SPARK_DEFAULTS, BenchmarkData, Scenario, Variant
from taxi_tuning.spark import apply_sql_conf


@dataclass(frozen=True)
class VariantResult:
    scenario: str
    scenario_title: str
    question: str
    variant: str
    description: str
    is_baseline: bool
    seconds: list[float]
    rows: int
    result_fingerprint: str
    join_strategies: list[str]
    skew_join: bool
    metrics: RunMetrics

    @property
    def median_seconds(self) -> float:
        return statistics.median(self.seconds)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> VariantResult:
        return cls(**{**data, "metrics": RunMetrics(**data["metrics"])})


@dataclass(frozen=True)
class BenchmarkReport:
    environment: dict[str, str]
    results: list[VariantResult] = field(default_factory=list)

    def to_json(self) -> str:
        return json.dumps(asdict(self), indent=2)

    @classmethod
    def from_json(cls, text: str) -> BenchmarkReport:
        data = json.loads(text)
        return cls(
            environment=data["environment"],
            results=[VariantResult.from_dict(r) for r in data["results"]],
        )


def fingerprint(rows: list[Row]) -> str:
    """A short hash of a result set, equal for equal answers regardless of row order.

    Different plans add up floats in a different order, so a sum of a billion dollars
    can differ in the last cent. Floats are compared to 9 significant digits instead.
    """

    def normalise(value: object) -> object:
        if isinstance(value, float) and math.isfinite(value):
            return float(f"{value:.9g}")
        return value

    canonical = sorted(repr(tuple(normalise(v) for v in row)) for row in rows)
    return hashlib.sha256("\n".join(canonical).encode()).hexdigest()[:12]


def run_variant(
    data: BenchmarkData,
    metrics_client: StageMetricsClient,
    scenario: Scenario,
    variant: Variant,
    repeats: int,
) -> VariantResult:
    spark = data.spark
    apply_sql_conf(spark, variant.effective_conf())
    # Warm-up, not timed. It gets its own job group so its stages are never counted
    # in a timed run's metrics.
    spark.sparkContext.setJobGroup(f"{scenario.key}.{variant.name}.warmup", "warm-up")
    variant.build(data).collect()

    timings: list[float] = []
    for attempt in range(repeats):
        job_group = f"{scenario.key}.{variant.name}.{attempt}"
        spark.sparkContext.setJobGroup(job_group, variant.description)
        df = variant.build(data)
        started = time.perf_counter()
        rows = df.collect()
        timings.append(round(time.perf_counter() - started, 3))

    plan = executed_plan_text(df)
    return VariantResult(
        scenario=scenario.key,
        scenario_title=scenario.title,
        question=scenario.question,
        variant=variant.name,
        description=variant.description,
        is_baseline=variant is scenario.baseline,
        seconds=timings,
        rows=len(rows),
        result_fingerprint=fingerprint(rows),
        join_strategies=join_strategies(plan),
        skew_join=uses_skew_join(plan),
        metrics=metrics_client.collect(job_group),  # metrics of the last timed run
    )


def describe_environment(
    spark: SparkSession, settings: Settings, trip_rows: int, repeats: int
) -> dict[str, str]:
    jvm_version = spark.sparkContext._jvm.System.getProperty("java.version")  # type: ignore[union-attr]
    return {
        "generated_at": datetime.now(UTC).strftime("%Y-%m-%d %H:%M UTC"),
        "spark_version": spark.version,
        "java_version": str(jvm_version),
        "python_version": platform.python_version(),
        "master": str(spark.sparkContext.master),
        "driver_memory": settings.spark_driver_memory,
        "cpu_count": str(os.cpu_count()),
        "machine": f"{platform.system()} {platform.machine()}",
        "months": f"{settings.months[0]} to {settings.months[-1]}",
        "trip_rows": str(trip_rows),
        "repeats": str(repeats),
    }


def run_benchmarks(
    data: BenchmarkData, settings: Settings, scenarios: list[Scenario], repeats: int
) -> BenchmarkReport:
    spark = data.spark
    client = StageMetricsClient(spark.sparkContext)
    report = BenchmarkReport(
        environment=describe_environment(spark, settings, data.flat_trips().count(), repeats)
    )
    for scenario in scenarios:
        for variant in scenario.variants:
            print(f"  {scenario.key} / {variant.name} ...", flush=True)
            result = run_variant(data, client, scenario, variant, repeats)
            print(f"    median {result.median_seconds:.2f}s over {result.seconds}", flush=True)
            report.results.append(result)
    apply_sql_conf(spark, SPARK_DEFAULTS)  # leave the session as we found it
    return report


def save_report(report: BenchmarkReport, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(report.to_json() + "\n")


def load_report(path: Path) -> BenchmarkReport:
    return BenchmarkReport.from_json(path.read_text())
