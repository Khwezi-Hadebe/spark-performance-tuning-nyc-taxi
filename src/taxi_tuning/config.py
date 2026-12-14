"""Settings for the project, read from environment variables (see .env.example).

Everything configurable lives here so the rest of the code never reads os.environ.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class YearMonth:
    """A calendar month, used to name and select TLC monthly files."""

    year: int
    month: int

    def __post_init__(self) -> None:
        if not 1 <= self.month <= 12:
            raise ValueError(f"month must be 1-12, got {self.month}")

    @classmethod
    def parse(cls, text: str) -> YearMonth:
        """Parse 'YYYY-MM'."""
        try:
            year_text, month_text = text.strip().split("-")
            return cls(int(year_text), int(month_text))
        except ValueError as exc:
            raise ValueError(f"expected YYYY-MM, got {text!r}") from exc

    def next(self) -> YearMonth:
        if self.month == 12:
            return YearMonth(self.year + 1, 1)
        return YearMonth(self.year, self.month + 1)

    def __str__(self) -> str:
        return f"{self.year:04d}-{self.month:02d}"


def parse_month_range(text: str) -> list[YearMonth]:
    """Expand 'YYYY-MM:YYYY-MM' (inclusive) or a single 'YYYY-MM' into a list of months."""
    start_text, _, end_text = text.partition(":")
    start = YearMonth.parse(start_text)
    end = YearMonth.parse(end_text) if end_text else start
    if (end.year, end.month) < (start.year, start.month):
        raise ValueError(f"range end {end} is before start {start}")

    months = [start]
    while months[-1] != end:
        months.append(months[-1].next())
    return months


@dataclass(frozen=True)
class Settings:
    """Runtime settings. Paths are derived from one data directory."""

    data_dir: Path
    months: list[YearMonth]
    spark_master: str
    spark_driver_memory: str
    bench_repeats: int

    @property
    def raw_dir(self) -> Path:
        """Monthly Parquet files exactly as the TLC publishes them."""
        return self.data_dir / "raw"

    @property
    def zone_lookup_path(self) -> Path:
        return self.raw_dir / "taxi_zone_lookup.csv"

    @property
    def flat_trips_path(self) -> Path:
        """Cleaned trips in one schema, written without partitioning (the 'before' layout)."""
        return self.data_dir / "trips_flat"

    @property
    def partitioned_trips_path(self) -> Path:
        """The same trips partitioned by pickup year and month (the 'after' layout)."""
        return self.data_dir / "trips_by_month"

    @property
    def zone_baselines_path(self) -> Path:
        """Per-zone fare baselines derived from the trips (a small feature table)."""
        return self.data_dir / "zone_fare_baselines"

    @property
    def spark_tmp_dir(self) -> Path:
        return self.data_dir / "spark-tmp"


def load_settings(env: dict[str, str] | None = None) -> Settings:
    """Build Settings from environment variables, falling back to sensible defaults."""
    source = dict(os.environ) if env is None else env
    repeats = int(source.get("BENCH_REPEATS", "3"))
    if repeats < 1:
        raise ValueError("BENCH_REPEATS must be at least 1")

    return Settings(
        data_dir=Path(source.get("TAXI_DATA_DIR", "data")),
        months=parse_month_range(source.get("TAXI_MONTHS", "2023-01:2023-12")),
        spark_master=source.get("SPARK_MASTER", "local[*]"),
        spark_driver_memory=source.get("SPARK_DRIVER_MEMORY", "8g"),
        bench_repeats=repeats,
    )
