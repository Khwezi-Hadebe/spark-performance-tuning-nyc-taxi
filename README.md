# Spark performance tuning: NYC taxi trips

A case study in making slow Spark jobs fast, using the public NYC TLC yellow taxi trip records. I take a few realistic queries, run them the naive way, then fix them with broadcast joins, partitioning, skew handling and Adaptive Query Execution (AQE), and measure every change with the same benchmark harness.

> Status: work in progress. This first milestone is the project skeleton: tooling, configuration and a local Spark session. The sections below marked "to come" are filled in by later commits.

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
make test    # run the tests
make lint    # ruff + mypy
```

## Results

To come.

## Next steps

To come.
