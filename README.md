# Spark performance tuning: NYC taxi trips

A case study in making slow Spark jobs fast, using the public NYC TLC yellow taxi trip records. I take a few realistic queries, run them the naive way, then fix them with broadcast joins, partitioning, skew handling and Adaptive Query Execution (AQE), and measure every change with the same benchmark harness.

> Status: work in progress. So far: tooling, the data pipeline, the four tuning scenarios and the benchmark harness with its Markdown and HTML reports. The measured results and findings come in the next commit.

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
make bench   # run every scenario, write results/benchmark.md and results/report.html
make report  # rebuild the reports from results/benchmark_results.json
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

## The scenarios

Each scenario is one business question answered several ways. The first variant is the baseline; the rest apply one technique each. They live in `src/taxi_tuning/scenarios.py`.

| Scenario | Question | Variants |
|---|---|---|
| Broadcast join | Trips and revenue per pickup to dropoff borough pair | sort-merge join, `broadcast()` hint, Spark 4 defaults |
| Skewed join | Per pickup zone, trips charged over 3x the zone's typical fare | plain shuffle join, salted join, AQE skew join |
| Partitioning and pruning | Daily totals for one month | flat layout, month-partitioned layout |
| Shuffle partitions | The three busiest hours of the week per zone | 200 partitions, hand-tuned 16, AQE coalescing |

## The benchmark harness

`make bench` (code in `src/taxi_tuning/runner.py`) treats every variant the same way:

1. reset every Spark setting a variant can touch to the Spark 4 default, then apply the variant's overrides;
2. run the query once untimed, to warm the JVM and the OS file cache;
3. run it `BENCH_REPEATS` times (default 3), timing `collect()` with a wall clock, and keep the median;
4. tag each run with a Spark job group and read its stage metrics from the Spark UI's REST API: rows scanned, bytes shuffled, number of tasks, and the slowest task divided by the median task (my skew measure);
5. read the final physical plan to record which join Spark actually used, and hash the result rows so I can show every variant returned the same answer.

The results land in `results/benchmark_results.json`, and `make report` turns that into `results/benchmark.md` and a static `results/report.html`.

## Results

To come.

## Next steps

To come.
