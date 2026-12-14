"""Command-line entry point: `uv run taxi-tuning <command>`."""

from __future__ import annotations

import argparse
from collections.abc import Callable, Sequence
from pathlib import Path

from taxi_tuning.config import Settings, load_settings
from taxi_tuning.download import download_all
from taxi_tuning.ingest import run_ingest
from taxi_tuning.report import render_html, render_markdown
from taxi_tuning.runner import BenchmarkReport, load_report, run_benchmarks, save_report
from taxi_tuning.scenarios import SCENARIOS, BenchmarkData, get_scenarios
from taxi_tuning.spark import build_spark

RESULTS_DIR = Path("results")
RESULTS_JSON = RESULTS_DIR / "benchmark_results.json"


def cmd_check(settings: Settings, _args: argparse.Namespace) -> None:
    """Start Spark and print the settings, to confirm Java and PySpark work."""
    spark = build_spark(settings, app_name="taxi-tuning-check")
    print(f"Spark {spark.version} on {spark.sparkContext.master}")
    print(f"Data directory: {settings.data_dir.resolve()}")
    print(f"Months: {settings.months[0]} to {settings.months[-1]} ({len(settings.months)})")
    print(f"Spark UI: {spark.sparkContext.uiWebUrl}")
    spark.stop()


def cmd_download(settings: Settings, _args: argparse.Namespace) -> None:
    """Download the zone lookup and the monthly trip files named by TAXI_MONTHS."""
    download_all(settings.months, settings.raw_dir)


def cmd_ingest(settings: Settings, _args: argparse.Namespace) -> None:
    """Clean the raw files and write the flat and month-partitioned layouts."""
    spark = build_spark(settings, app_name="taxi-tuning-ingest")
    summary = run_ingest(spark, settings)
    print(f"Ingested {summary.rows:,} trips from {summary.months} monthly files")
    print(f"  flat layout:        {settings.flat_trips_path}")
    print(f"  partitioned layout: {settings.partitioned_trips_path}")
    spark.stop()


def write_report_files(report: BenchmarkReport) -> None:
    RESULTS_DIR.mkdir(exist_ok=True)
    (RESULTS_DIR / "benchmark.md").write_text(render_markdown(report))
    (RESULTS_DIR / "report.html").write_text(render_html(report))
    print(f"Wrote {RESULTS_DIR}/benchmark.md and {RESULTS_DIR}/report.html")


def cmd_bench(settings: Settings, args: argparse.Namespace) -> None:
    """Run the benchmark scenarios on the ingested data and save the results."""
    if not settings.partitioned_trips_path.exists():
        raise SystemExit("No ingested data found. Run `make data` first.")
    scenarios = get_scenarios(args.scenario)
    repeats = args.repeats or settings.bench_repeats

    spark = build_spark(settings, app_name="taxi-tuning-bench")
    last = settings.months[-1]
    data = BenchmarkData(
        spark=spark,
        flat_trips_path=settings.flat_trips_path,
        partitioned_trips_path=settings.partitioned_trips_path,
        zone_lookup_path=settings.zone_lookup_path,
        zone_baselines_path=settings.zone_baselines_path,
        probe_year=last.year,
        probe_month=last.month,
    )
    print(f"Benchmarking {len(scenarios)} scenario(s), {repeats} timed run(s) per variant")
    print(f"Watch it live in the Spark UI: {spark.sparkContext.uiWebUrl}")
    report = run_benchmarks(data, settings, scenarios, repeats)
    spark.stop()

    save_report(report, RESULTS_JSON)
    write_report_files(report)


def cmd_report(_settings: Settings, _args: argparse.Namespace) -> None:
    """Rebuild the Markdown and HTML reports from the saved JSON results."""
    if not RESULTS_JSON.exists():
        raise SystemExit(f"{RESULTS_JSON} not found. Run `make bench` first.")
    write_report_files(load_report(RESULTS_JSON))


Command = Callable[[Settings, argparse.Namespace], None]


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="taxi-tuning", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    check = commands.add_parser("check", help="Start Spark and print the settings")
    check.set_defaults(handler=cmd_check)

    download = commands.add_parser("download", help="Download TLC trip files and zone lookup")
    download.set_defaults(handler=cmd_download)

    ingest = commands.add_parser("ingest", help="Clean raw files into flat and partitioned layouts")
    ingest.set_defaults(handler=cmd_ingest)

    bench = commands.add_parser("bench", help="Run the before/after benchmark scenarios")
    bench.add_argument(
        "--scenario",
        action="append",
        choices=[s.key for s in SCENARIOS],
        help="Run only this scenario (repeat the flag for several). Default: all.",
    )
    bench.add_argument("--repeats", type=int, help="Timed runs per variant (overrides .env)")
    bench.set_defaults(handler=cmd_bench)

    report = commands.add_parser("report", help="Rebuild results/*.md and *.html from JSON")
    report.set_defaults(handler=cmd_report)

    return parser


def main(argv: Sequence[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    handler: Command = args.handler
    handler(load_settings(), args)


if __name__ == "__main__":
    main()
