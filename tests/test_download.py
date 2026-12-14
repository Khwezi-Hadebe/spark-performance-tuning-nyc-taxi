from pathlib import Path

from taxi_tuning.config import YearMonth
from taxi_tuning.download import is_already_downloaded, trip_file_name, trip_file_url


def test_trip_file_url_matches_tlc_naming() -> None:
    month = YearMonth(2023, 3)
    assert trip_file_name(month) == "yellow_tripdata_2023-03.parquet"
    assert trip_file_url(month).endswith("/trip-data/yellow_tripdata_2023-03.parquet")


def test_is_already_downloaded_checks_existence_and_size(tmp_path: Path) -> None:
    dest = tmp_path / "file.parquet"
    assert not is_already_downloaded(dest, 10)

    dest.write_bytes(b"12345")
    assert is_already_downloaded(dest, 5)
    assert not is_already_downloaded(dest, 10)  # truncated copy gets fetched again
    assert is_already_downloaded(dest, None)
