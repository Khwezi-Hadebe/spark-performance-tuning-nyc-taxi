# Spark performance tuning: NYC taxi trips

A case study in making slow Spark jobs fast, using the public NYC TLC yellow taxi trip records. I take a few realistic queries, run them the naive way, then fix them with broadcast joins, partitioning, skew handling and Adaptive Query Execution (AQE), and measure every change with the same benchmark harness.

> Status: work in progress. So far: tooling, configuration, and the data pipeline that downloads the TLC files and writes them in two layouts. The benchmark scenarios come in later commits.

## Why this matters

To come.

## Architecture

To come.

## Tech stack

- PySpark 4.3 in local mode (Java 21)
- Python 3.12, managed with uv
- pytest, ruff and mypy

## Running it locally

You need Java 17 or 21 on your PATH (`java -version`) and [uv](https://docs.astral.sh/uv/).

```bash
make setup   # install dependencies into .venv and create .env
make check   # start Spark once and print the settings
make data    # download the TLC files and build both layouts
make test    # run the tests
make lint    # ruff + mypy
```

## Data

The NYC Taxi and Limousine Commission publishes every yellow cab trip as monthly Parquet files ([TLC trip record data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)). No account is needed. `make download` fetches the months in `TAXI_MONTHS` (set in `.env`) plus the 265-row taxi zone lookup into `data/raw/`, which is gitignored.

`make ingest` then:

1. reads each month on its own and casts it to one schema (the files drift: `passenger_count` is a double in some months and a long in others, `airport_fee` is sometimes `Airport_fee`);
2. drops rows that are filed in the wrong month or physically implausible (zero or 200+ mile trips, negative totals, trips that end before they start);
3. writes the same rows twice: `data/trips_flat` (no partitioning) and `data/trips_by_month` (partitioned by pickup year and month);
4. writes `data/zone_fare_baselines`, a one-row-per-zone feature table used by the skewed-join scenario.

With `TAXI_MONTHS=2022-01:2023-12` that is 75,742,490 cleaned trips; ingest took about 10 minutes on my laptop.

## Results

To come.

## Next steps

To come.
