from taxi_tuning.metrics import RunMetrics
from taxi_tuning.report import (
    format_bytes,
    format_speedup,
    group_by_scenario,
    render_html,
    render_markdown,
    summary_table,
)
from taxi_tuning.runner import BenchmarkReport, VariantResult
from taxi_tuning.theme import AQUA, css_root


def _result(variant: str, seconds: list[float], baseline: bool, fp: str = "abc") -> VariantResult:
    return VariantResult(
        scenario="broadcast_join",
        scenario_title="Broadcast join",
        question="Trips per borough pair.",
        variant=variant,
        description=f"{variant} <desc>",
        is_baseline=baseline,
        seconds=seconds,
        rows=49,
        result_fingerprint=fp,
        join_strategies=["SortMergeJoin"] if baseline else ["BroadcastHashJoin"],
        skew_join=False,
        metrics=RunMetrics(4, 220, 2_000_000, 500_000, 3.5, 1200.0),
    )


def sample_report() -> BenchmarkReport:
    return BenchmarkReport(
        environment={"trip_rows": "1000", "spark_version": "4.3.0", "repeats": "3"},
        results=[
            _result("sort_merge_join", [10.0, 12.0, 11.0], baseline=True),
            _result("broadcast_hint", [2.0, 2.5, 2.2], baseline=False),
        ],
    )


def test_format_helpers() -> None:
    assert format_bytes(512) == "512 B"
    assert format_bytes(1536) == "1.5 KB"
    assert format_bytes(3 * 1024**3) == "3.0 GB"
    assert format_speedup(5.0) == "5.0x faster"
    assert format_speedup(0.5) == "2.0x slower"
    assert format_speedup(1.02) == "about the same"


def test_grouping_finds_baseline_and_fastest() -> None:
    (scenario,) = group_by_scenario(sample_report())
    assert scenario.baseline.variant == "sort_merge_join"
    assert scenario.fastest.variant == "broadcast_hint"
    assert round(scenario.speedup_of(scenario.fastest), 1) == 5.0


def test_summary_table_shows_before_and_after() -> None:
    table = summary_table(sample_report())
    assert (
        "| Broadcast join | sort_merge_join | broadcast_hint | 11.00 | 2.20 | 5.0x faster |"
        in table
    )


def test_markdown_flags_a_variant_with_a_different_answer() -> None:
    report = sample_report()
    report.results.append(_result("broken", [1.0], baseline=False, fp="different"))
    assert "| NO |" in render_markdown(report)


def test_html_escapes_text_and_uses_theme_tokens() -> None:
    page = render_html(sample_report())
    assert "&lt;desc&gt;" in page and "<desc>" not in page
    assert AQUA in page
    assert "5.0x" in page
    assert "—" not in page  # house style: no em dashes in UI text


def test_html_has_an_empty_state() -> None:
    page = render_html(BenchmarkReport(environment={}))
    assert "No results yet" in page


def test_css_root_lists_every_token() -> None:
    assert css_root().startswith(":root {")
    assert "--bar-best" in css_root()


def test_summary_says_so_when_the_baseline_wins() -> None:
    report = BenchmarkReport(
        environment={},
        results=[
            _result("sort_merge_join", [1.0], baseline=True),
            _result("broadcast_hint", [3.0], baseline=False),
        ],
    )
    assert "baseline was fastest" in summary_table(report)
    assert "No variant beat" in render_html(report)
