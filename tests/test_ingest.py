from datetime import datetime
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from taxi_tuning.config import Settings, YearMonth
from taxi_tuning.download import trip_file_name
from taxi_tuning.ingest import (
    clean_trips,
    month_bounds,
    read_month,
    run_ingest,
    zone_fare_baselines,
)
from taxi_tuning.schema import TRIP_COLUMNS, normalise_trips, read_zones
from tests.factories import ZONES, raw_trip, raw_trips_df, write_zone_csv

JANUARY = YearMonth(2023, 1)


def test_normalise_renames_casts_and_finds_columns_case_insensitively(
    spark: SparkSession,
) -> None:
    trips = normalise_trips(raw_trips_df(spark, [raw_trip(Airport_fee=1.75)]))

    assert trips.columns == [target for _, target, _ in TRIP_COLUMNS]
    assert dict(trips.dtypes)["passenger_count"] == "int"
    assert trips.first()["airport_fee"] == 1.75  # type: ignore[index]


def test_normalise_fills_a_missing_column_with_nulls(spark: SparkSession) -> None:
    raw = raw_trips_df(spark, [raw_trip()]).drop("Airport_fee")
    trips = normalise_trips(raw)
    assert dict(trips.dtypes)["airport_fee"] == "double"
    assert trips.first()["airport_fee"] is None  # type: ignore[index]


def test_month_bounds_cover_exactly_one_month() -> None:
    assert month_bounds(YearMonth(2023, 12)) == (datetime(2023, 12, 1), datetime(2024, 1, 1))


@pytest.mark.parametrize(
    "overrides",
    [
        {"pickup": datetime(2009, 1, 1, 0, 5)},  # filed in the wrong month
        {"pickup": datetime(2023, 2, 1, 0, 0)},  # first instant of next month
        {"trip_distance": 0.0},
        {"trip_distance": 500.0},
        {"total_amount": -5.0},
        {"PULocationID": 264 + 2},  # outside the 1-265 zone range
        {"tpep_dropoff_datetime": datetime(2023, 1, 15, 8, 0)},  # ends before it starts
    ],
)
def test_clean_trips_drops_implausible_rows(
    spark: SparkSession, overrides: dict[str, object]
) -> None:
    rows = [raw_trip(), raw_trip(**overrides)]
    cleaned = clean_trips(normalise_trips(raw_trips_df(spark, rows)), JANUARY)
    assert cleaned.count() == 1


def test_read_zones_uses_our_column_names(spark: SparkSession, tmp_path: Path) -> None:
    csv = tmp_path / "zones.csv"
    write_zone_csv(csv)
    zones = read_zones(spark, csv)
    assert zones.columns == ["zone_id", "borough", "zone", "service_zone"]
    assert zones.count() == len(ZONES)


def _write_raw_month(spark: SparkSession, raw_dir: Path, month: YearMonth, rows: int) -> None:
    pickups = [datetime(month.year, month.month, 1 + i % 27, 9) for i in range(rows)]
    df = raw_trips_df(spark, [raw_trip(pickup=p) for p in pickups])
    df.coalesce(1).write.mode("overwrite").parquet(str(raw_dir / "tmp"))
    part = next((raw_dir / "tmp").glob("*.parquet"))
    part.rename(raw_dir / trip_file_name(month))


def test_run_ingest_writes_matching_flat_and_partitioned_layouts(
    spark: SparkSession, tmp_path: Path
) -> None:
    months = [YearMonth(2023, 1), YearMonth(2023, 2)]
    settings = Settings(tmp_path, months, "local[2]", "1g", 1)
    settings.raw_dir.mkdir(parents=True)
    _write_raw_month(spark, settings.raw_dir, months[0], rows=5)
    _write_raw_month(spark, settings.raw_dir, months[1], rows=3)

    summary = run_ingest(spark, settings)

    assert summary.rows == 8
    month_dirs = sorted(
        p.name for p in (settings.partitioned_trips_path / "pickup_year=2023").iterdir()
    )
    assert month_dirs == ["pickup_month=1", "pickup_month=2"]
    partitioned = spark.read.parquet(str(settings.partitioned_trips_path))
    assert partitioned.where("pickup_month = 2").count() == 3
    assert spark.read.parquet(str(settings.zone_baselines_path)).count() == 1


def test_run_ingest_fails_clearly_when_files_are_missing(
    spark: SparkSession, tmp_path: Path
) -> None:
    settings = Settings(tmp_path, [JANUARY], "local[2]", "1g", 1)
    with pytest.raises(FileNotFoundError, match="make download"):
        run_ingest(spark, settings)


def test_read_month_adds_partition_columns(spark: SparkSession, tmp_path: Path) -> None:
    _write_raw_month(spark, tmp_path, JANUARY, rows=2)
    trips = read_month(spark, tmp_path, JANUARY)
    row = trips.select("pickup_year", "pickup_month").first()
    assert row is not None
    assert (row.pickup_year, row.pickup_month) == (2023, 1)


def test_zone_fare_baselines_has_one_row_per_pickup_zone(spark: SparkSession) -> None:
    rows = [
        raw_trip(PULocationID=132, fare_amount=70.0, trip_distance=17.5),
        raw_trip(PULocationID=132, fare_amount=50.0, trip_distance=12.5),
        raw_trip(PULocationID=161, fare_amount=10.0, trip_distance=2.0),
    ]
    baselines = zone_fare_baselines(normalise_trips(raw_trips_df(spark, rows)))
    by_zone = {r.pickup_zone_id: r for r in baselines.collect()}
    assert set(by_zone) == {132, 161}
    assert by_zone[132].zone_avg_fare == 60.0
    assert by_zone[132].zone_fare_per_mile == 4.0
