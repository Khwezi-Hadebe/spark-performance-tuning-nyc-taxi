"""Turns a saved BenchmarkReport into a Markdown results table and a static HTML page."""

from __future__ import annotations

import html
from dataclasses import dataclass
from importlib import resources
from itertools import groupby
from string import Template

from taxi_tuning.runner import BenchmarkReport, VariantResult
from taxi_tuning.theme import css_root

# ---------------------------------------------------------------------------
# Formatting helpers
# ---------------------------------------------------------------------------


def format_bytes(n: int) -> str:
    size = float(n)
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024 or unit == "GB":
            return f"{size:.0f} {unit}" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    raise AssertionError("unreachable")


def speedup(baseline_seconds: float, seconds: float) -> float:
    """How many times faster than the baseline (below 1.0 means slower)."""
    return baseline_seconds / seconds if seconds > 0 else float("inf")


def format_speedup(factor: float) -> str:
    if 0.95 <= factor <= 1.05:
        return "about the same"
    if factor > 1:
        return f"{factor:.1f}x faster"
    return f"{1 / factor:.1f}x slower"


@dataclass(frozen=True)
class ScenarioResults:
    """One scenario's variants, in the order they ran (baseline first)."""

    key: str
    title: str
    question: str
    variants: list[VariantResult]

    @property
    def baseline(self) -> VariantResult:
        return next(v for v in self.variants if v.is_baseline)

    @property
    def fastest(self) -> VariantResult:
        return min(self.variants, key=lambda v: v.median_seconds)

    def speedup_of(self, variant: VariantResult) -> float:
        return speedup(self.baseline.median_seconds, variant.median_seconds)

    def answers_match(self, variant: VariantResult) -> bool:
        return variant.result_fingerprint == self.baseline.result_fingerprint


def group_by_scenario(report: BenchmarkReport) -> list[ScenarioResults]:
    return [
        ScenarioResults(key, items[0].scenario_title, items[0].question, items)
        for key, group in groupby(report.results, key=lambda r: r.scenario)
        for items in [list(group)]
    ]


# ---------------------------------------------------------------------------
# Markdown
# ---------------------------------------------------------------------------


def summary_table(report: BenchmarkReport) -> str:
    """One row per scenario: the baseline against the fastest variant."""
    lines = [
        "| Scenario | Before (baseline) | After (fastest) | Before s | After s | Change |",
        "|---|---|---|---:|---:|---|",
    ]
    for s in group_by_scenario(report):
        best = s.fastest
        change = "baseline was fastest" if best.is_baseline else format_speedup(s.speedup_of(best))
        lines.append(
            f"| {s.title} | {s.baseline.variant} | {best.variant} | "
            f"{s.baseline.median_seconds:.2f} | {best.median_seconds:.2f} | {change} |"
        )
    return "\n".join(lines)


def detailed_tables(report: BenchmarkReport) -> str:
    """Every variant with its metrics, one table per scenario."""
    sections: list[str] = []
    for s in group_by_scenario(report):
        rows = [
            f"### {s.title}",
            "",
            s.question,
            "",
            "| Variant | Median s | vs baseline | Join | Rows scanned | Shuffle written "
            "| Tasks | Worst task skew | Same answer |",
            "|---|---:|---|---|---:|---:|---:|---:|---|",
        ]
        for v in s.variants:
            join = ", ".join(v.join_strategies) or "none"
            if v.skew_join:
                join += " (skew split)"
            rows.append(
                f"| {v.variant} | {v.median_seconds:.2f} | {format_speedup(s.speedup_of(v))} | "
                f"{join} | {v.metrics.input_rows:,} | "
                f"{format_bytes(v.metrics.shuffle_bytes)} | {v.metrics.tasks} | "
                f"{v.metrics.max_skew_ratio:.1f}x | {'yes' if s.answers_match(v) else 'NO'} |"
            )
        sections.append("\n".join(rows))
    return "\n\n".join(sections)


def environment_line(report: BenchmarkReport) -> str:
    env = report.environment
    rows = int(env.get("trip_rows", "0"))
    return (
        f"{rows:,} trips ({env.get('months')}), Spark {env.get('spark_version')} "
        f"on {env.get('master')}, {env.get('cpu_count')} logical CPUs, driver memory "
        f"{env.get('driver_memory')}, Java {env.get('java_version')}, {env.get('machine')}. "
        f"Median of {env.get('repeats')} timed runs after one warm-up run. "
        f"Generated {env.get('generated_at')}."
    )


def render_markdown(report: BenchmarkReport) -> str:
    return "\n".join(
        [
            "# Benchmark results",
            "",
            environment_line(report),
            "",
            "## Before and after",
            "",
            summary_table(report),
            "",
            "## Every variant",
            "",
            "Worst task skew is the slowest task divided by the median task in the most "
            "uneven shuffle stage (1.0x means perfectly even). Same answer compares a hash "
            "of each variant's result rows with the baseline's.",
            "",
            detailed_tables(report),
            "",
        ]
    )


# ---------------------------------------------------------------------------
# HTML
# ---------------------------------------------------------------------------


def _asset(name: str) -> str:
    return resources.files("taxi_tuning").joinpath("templates", name).read_text()


def _bar_role(s: ScenarioResults, v: VariantResult) -> str:
    if v is s.fastest and not v.is_baseline:
        return "best"
    return "baseline" if v.is_baseline else "variant"


def _scenario_card(s: ScenarioResults) -> str:
    slowest = max(v.median_seconds for v in s.variants) or 1.0
    bars = []
    for v in s.variants:
        width = max(2.0, 100 * v.median_seconds / slowest)
        change = "baseline" if v.is_baseline else format_speedup(s.speedup_of(v))
        tooltip = (
            f"{v.variant}: median {v.median_seconds:.2f}s, runs {v.seconds}, "
            f"{', '.join(v.join_strategies) or 'no join'}"
        )
        bars.append(
            f"""
        <li class="bar-row bar-{_bar_role(s, v)}" title="{html.escape(tooltip)}" tabindex="0">
          <div class="bar-label">
            <span class="bar-name">{html.escape(v.variant)}</span>
            <span class="bar-desc">{html.escape(v.description)}</span>
          </div>
          <div class="bar-track"><div class="bar-fill" style="width: {width:.1f}%"></div></div>
          <div class="bar-value"><span>{v.median_seconds:.2f}s</span>
            <span class="bar-change">{html.escape(change)}</span></div>
        </li>"""
        )

    table_rows = "".join(
        f"<tr><td>{html.escape(v.variant)}</td>"
        f"<td>{html.escape(', '.join(v.join_strategies) or 'none')}"
        f"{' (skew split)' if v.skew_join else ''}</td>"
        f"<td>{v.metrics.input_rows:,}</td>"
        f"<td>{format_bytes(v.metrics.shuffle_bytes)}</td>"
        f"<td>{v.metrics.tasks}</td>"
        f"<td>{v.metrics.max_skew_ratio:.1f}x</td>"
        f"<td>{'yes' if s.answers_match(v) else 'no'}</td></tr>"
        for v in s.variants
    )
    return f"""
    <section class="card scenario" id="{html.escape(s.key)}">
      <header class="scenario-head">
        <h2>{html.escape(s.title)}</h2>
        <p class="question">{html.escape(s.question)}</p>
      </header>
      <ul class="bars" aria-label="Median seconds per variant, shorter is faster">{"".join(bars)}
      </ul>
      <details class="metrics">
        <summary>Stage metrics</summary>
        <div class="table-wrap">
          <table>
            <thead><tr><th>Variant</th><th>Join</th><th>Rows scanned</th><th>Shuffle written</th>
              <th>Tasks</th><th>Worst task skew</th><th>Same answer</th></tr></thead>
            <tbody>{table_rows}</tbody>
          </table>
        </div>
      </details>
    </section>"""


def _kpi_note(s: ScenarioResults) -> str:
    best = s.fastest
    if best.is_baseline:
        return f"No variant beat the {s.baseline.median_seconds:.1f}s baseline"
    return (
        f"{s.baseline.median_seconds:.1f}s to {best.median_seconds:.1f}s "
        f"with {html.escape(best.variant)}"
    )


def _kpi(s: ScenarioResults) -> str:
    best = s.fastest
    factor = s.speedup_of(best)
    headline = "1.0x" if best.is_baseline else f"{factor:.1f}x"
    return f"""
      <a class="kpi{" kpi-flat" if best.is_baseline else ""}" href="#{html.escape(s.key)}">
        <span class="kpi-title">{html.escape(s.title)}</span>
        <span class="kpi-value">{headline}</span>
        <span class="kpi-note">{_kpi_note(s)}</span>
      </a>"""


def render_html(report: BenchmarkReport) -> str:
    scenarios = group_by_scenario(report)
    if scenarios:
        body = f'<div class="kpis">{"".join(_kpi(s) for s in scenarios)}</div>' + "".join(
            _scenario_card(s) for s in scenarios
        )
    else:
        body = (
            '<section class="card empty"><h2>No results yet</h2>'
            "<p>Run <code>make bench</code> to benchmark the scenarios, then "
            "<code>make report</code> to rebuild this page.</p></section>"
        )
    return Template(_asset("report.html")).substitute(
        styles=css_root() + "\n" + _asset("report.css"),
        environment=html.escape(environment_line(report)),
        body=body,
    )
