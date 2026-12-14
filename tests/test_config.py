from pathlib import Path

import pytest

from taxi_tuning.config import YearMonth, load_settings, parse_month_range


def test_parse_month_range_is_inclusive_and_crosses_years() -> None:
    months = parse_month_range("2022-11:2023-02")
    assert [str(m) for m in months] == ["2022-11", "2022-12", "2023-01", "2023-02"]


def test_single_month_is_allowed() -> None:
    assert parse_month_range("2023-05") == [YearMonth(2023, 5)]


@pytest.mark.parametrize("bad", ["2023", "2023-13", "abc-01", "2023-05:2023-01"])
def test_bad_month_ranges_are_rejected(bad: str) -> None:
    with pytest.raises(ValueError):
        parse_month_range(bad)


def test_load_settings_uses_defaults_and_derives_paths() -> None:
    settings = load_settings({"TAXI_DATA_DIR": "/tmp/taxi"})
    assert settings.data_dir == Path("/tmp/taxi")
    assert len(settings.months) == 12
    assert settings.partitioned_trips_path == Path("/tmp/taxi/trips_by_month")
    assert settings.bench_repeats == 3


def test_load_settings_rejects_zero_repeats() -> None:
    with pytest.raises(ValueError):
        load_settings({"BENCH_REPEATS": "0"})
