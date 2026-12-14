"""Command-line entry point: `uv run taxi-tuning <command>`."""

from __future__ import annotations

import argparse
from collections.abc import Callable, Sequence

from taxi_tuning.config import Settings, load_settings
from taxi_tuning.spark import build_spark


def cmd_check(settings: Settings, _args: argparse.Namespace) -> None:
    """Start Spark and print the settings, to confirm Java and PySpark work."""
    spark = build_spark(settings, app_name="taxi-tuning-check")
    print(f"Spark {spark.version} on {spark.sparkContext.master}")
    print(f"Data directory: {settings.data_dir.resolve()}")
    print(f"Months: {settings.months[0]} to {settings.months[-1]} ({len(settings.months)})")
    print(f"Spark UI: {spark.sparkContext.uiWebUrl}")
    spark.stop()


Command = Callable[[Settings, argparse.Namespace], None]


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="taxi-tuning", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    check = commands.add_parser("check", help="Start Spark and print the settings")
    check.set_defaults(handler=cmd_check)

    return parser


def main(argv: Sequence[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    handler: Command = args.handler
    handler(load_settings(), args)


if __name__ == "__main__":
    main()
