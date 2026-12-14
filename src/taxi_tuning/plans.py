"""Reads the physical plan Spark actually ran, to report which join strategy it chose."""

from __future__ import annotations

from pyspark.sql import DataFrame

JOIN_OPERATORS = ("BroadcastHashJoin", "SortMergeJoin", "ShuffledHashJoin")


def executed_plan_text(df: DataFrame) -> str:
    """The physical plan as text. Call after an action, so AQE's final plan is shown.

    PySpark has no public API for the plan object, so this reaches into the JVM
    DataFrame. explain() would print the same thing to stdout instead of returning it.
    """
    return str(df._jdf.queryExecution().executedPlan().toString())


def join_strategies(plan_text: str) -> list[str]:
    """Join operators in the plan, most frequent first, e.g. ['BroadcastHashJoin']."""
    counts = {op: plan_text.count(op) for op in JOIN_OPERATORS}
    return [op for op, n in sorted(counts.items(), key=lambda kv: -kv[1]) if n > 0]


def uses_skew_join(plan_text: str) -> bool:
    """True when AQE split skewed partitions in a sort-merge join."""
    # AQE prints the rewritten operator as "SortMergeJoin(skew=true)".
    return "skew=true" in plan_text
