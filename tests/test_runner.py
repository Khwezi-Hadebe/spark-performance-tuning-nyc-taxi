"""Runs the real harness end to end on the small synthetic data set."""

from pathlib import Path

from pyspark.sql import Row

from taxi_tuning.config import Settings
from taxi_tuning.runner import (
    BenchmarkReport,
    fingerprint,
    load_report,
    run_benchmarks,
    save_report,
)
from taxi_tuning.scenarios import BenchmarkData, get_scenarios
from tests.test_report import sample_report


def test_fingerprint_ignores_row_order_and_float_noise() -> None:
    a = [Row(k=1, v=0.1 + 0.2), Row(k=2, v=1175819145.27)]
    b = [Row(k=2, v=1175819145.26), Row(k=1, v=0.3)]  # one cent apart on ~1.2 billion
    assert fingerprint(a) == fingerprint(b)
    assert fingerprint(a) != fingerprint([Row(k=1, v=0.4), Row(k=2, v=1175819145.27)])


def test_run_benchmarks_times_every_variant_and_reads_metrics(
    benchmark_data: BenchmarkData, test_settings: Settings
) -> None:
    scenarios = get_scenarios(["broadcast_join", "skewed_join"])
    report = run_benchmarks(benchmark_data, test_settings, scenarios, repeats=2)

    assert [r.variant for r in report.results] == [v.name for s in scenarios for v in s.variants]
    for result in report.results:
        assert len(result.seconds) == 2
        assert result.metrics.stages > 0
        assert result.metrics.input_rows > 0
    assert report.results[0].is_baseline
    assert report.results[1].join_strategies == ["BroadcastHashJoin"]
    # every variant of a scenario gives the same answer
    for key in ("broadcast_join", "skewed_join"):
        prints = {r.result_fingerprint for r in report.results if r.scenario == key}
        assert len(prints) == 1, key
    assert benchmark_data.spark.conf.get("spark.sql.adaptive.enabled") == "true"


def test_report_round_trips_through_json(tmp_path: Path) -> None:
    path = tmp_path / "results.json"
    save_report(sample_report(), path)
    loaded = load_report(path)
    assert isinstance(loaded, BenchmarkReport)
    assert loaded == sample_report()
