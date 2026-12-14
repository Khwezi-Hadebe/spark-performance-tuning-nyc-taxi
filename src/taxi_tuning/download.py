"""Downloads the public NYC TLC yellow taxi trip files and the taxi zone lookup.

Source: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
Files are served from a public CloudFront bucket; no account or key is needed.
"""

from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path

import requests

from taxi_tuning.config import YearMonth

BASE_URL = "https://d37ci6vzurychx.cloudfront.net"
ZONE_LOOKUP_URL = f"{BASE_URL}/misc/taxi_zone_lookup.csv"
CHUNK_BYTES = 1024 * 1024
TIMEOUT_SECONDS = 60


def trip_file_name(month: YearMonth) -> str:
    return f"yellow_tripdata_{month}.parquet"


def trip_file_url(month: YearMonth) -> str:
    return f"{BASE_URL}/trip-data/{trip_file_name(month)}"


def remote_size(session: requests.Session, url: str) -> int | None:
    """Content length of a remote file, or None if the server does not say."""
    response = session.head(url, timeout=TIMEOUT_SECONDS, allow_redirects=True)
    response.raise_for_status()
    length = response.headers.get("Content-Length")
    return int(length) if length else None


def is_already_downloaded(dest: Path, expected_size: int | None) -> bool:
    """True when the file exists and (if the size is known) is complete."""
    if not dest.exists():
        return False
    return expected_size is None or dest.stat().st_size == expected_size


def download_file(session: requests.Session, url: str, dest: Path) -> bool:
    """Stream url to dest. Returns False if a complete copy was already there.

    Writes to a .part file first so an interrupted download is never mistaken
    for a finished one.
    """
    if is_already_downloaded(dest, remote_size(session, url)):
        return False

    dest.parent.mkdir(parents=True, exist_ok=True)
    partial = dest.with_suffix(dest.suffix + ".part")
    with session.get(url, stream=True, timeout=TIMEOUT_SECONDS) as response:
        response.raise_for_status()
        with partial.open("wb") as handle:
            for chunk in response.iter_content(chunk_size=CHUNK_BYTES):
                handle.write(chunk)
    partial.replace(dest)
    return True


def download_all(months: Iterable[YearMonth], raw_dir: Path) -> list[Path]:
    """Download the zone lookup and one Parquet file per month into raw_dir."""
    targets = [(ZONE_LOOKUP_URL, raw_dir / "taxi_zone_lookup.csv")]
    targets += [(trip_file_url(m), raw_dir / trip_file_name(m)) for m in months]

    with requests.Session() as session:
        session.headers["User-Agent"] = "taxi-tuning-portfolio-project"
        for url, dest in targets:
            fetched = download_file(session, url, dest)
            print(f"{'downloaded' if fetched else 'already have'} {dest.name}")
    return [dest for _, dest in targets]
