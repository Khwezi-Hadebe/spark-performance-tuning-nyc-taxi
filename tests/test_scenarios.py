"""Every variant of a scenario must give the same answer; only the execution may differ."""

from __future__ import annotations

import math

import pytest
from pyspark.sql import DataFrame, Row

from taxi_tuning.plans import executed_plan_text, join_strategies, uses_skew_join
from taxi_tuning.scenarios import (
    SCENARIOS,
    SPARK_DEFAULTS,
    BenchmarkData,
    Scenario,
    Variant,
    get_scenarios,
)
from taxi_tuning.spark import apply_sql_conf


def _run(data: BenchmarkData, variant: Variant) -> tuple[list[Row], str]:
    apply_sql_conf(data.spark, variant.effective_conf())
    df: DataFrame = variant.build(data)
    rows = df.collect()
    return rows, executed_plan_text(df)


def _normalised(rows: list[Row]) -> list[tuple[object, ...]]:
    """Sort rows and round floats so different summation orders compare equal."""

    def clean(value: object) -> object:
        return round(value, 6) if isinstance(value, float) and not math.isnan(value) else value

    return sorted(tuple(clean(v) for v in row) for row in rows)


@pytest.mark.parametrize("scenario", SCENARIOS, ids=lambda s: s.key)
def test_all_variants_return_the_same_rows(
    benchmark_data: BenchmarkData, scenario: Scenario
) -> None:
    expected, _ = _run(benchmark_data, scenario.baseline)
    assert expected, "baseline returned no rows; the test data is not exercising the query"
    for variant in scenario.variants[1:]:
        actual, _ = _run(benchmark_data, variant)
        assert _normalised(actual) == _normalised(expected), variant.name


def _variant(scenario_key: str, variant_name: str) -> Variant:
    scenario = get_scenarios([scenario_key])[0]
    return next(v for v in scenario.variants if v.name == variant_name)


def test_broadcast_baseline_really_uses_sort_merge_join(benchmark_data: BenchmarkData) -> None:
    _, plan = _run(benchmark_data, _variant("broadcast_join", "sort_merge_join"))
    assert join_strategies(plan) == ["SortMergeJoin"]


@pytest.mark.parametrize("name", ["broadcast_hint", "spark_defaults"])
def test_broadcast_variants_use_broadcast_hash_join(
    benchmark_data: BenchmarkData, name: str
) -> None:
    _, plan = _run(benchmark_data, _variant("broadcast_join", name))
    assert join_strategies(plan) == ["BroadcastHashJoin"]


@pytest.mark.parametrize("key", ["skewed_join", "dominant_key_skew"])
def test_skew_scenarios_keep_a_shuffle_join(benchmark_data: BenchmarkData, key: str) -> None:
    for variant in get_scenarios([key])[0].variants:
        if variant.name == "broadcast_hint":
            continue  # the one variant that is meant to avoid the shuffle
        _, plan = _run(benchmark_data, variant)
        assert "BroadcastHashJoin" not in plan, variant.name


def test_variant_conf_starts_from_spark_defaults() -> None:
    conf = _variant("skewed_join", "shuffle_join").effective_conf()
    assert set(conf) == set(SPARK_DEFAULTS)
    assert conf["spark.sql.adaptive.enabled"] == "false"
    assert conf["spark.sql.autoBroadcastJoinThreshold"] == "-1"


def test_get_scenarios_rejects_unknown_keys() -> None:
    with pytest.raises(KeyError, match="nope"):
        get_scenarios(["nope"])


def test_plan_helpers_parse_plan_text() -> None:
    plan = "SortMergeJoin(skew=true) [a], [b]\n+- SortMergeJoin [c]\nBroadcastHashJoin"
    assert join_strategies(plan) == ["SortMergeJoin", "BroadcastHashJoin"]
    assert uses_skew_join(plan)
    assert not uses_skew_join("SortMergeJoin [a], [b]")
