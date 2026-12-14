# Spark performance tuning: NYC taxi trips

A case study in making slow Spark jobs faster, and in measuring whether a "fix" actually helps. I took 75.7 million NYC yellow taxi trips, wrote five realistic queries, ran each one the naive way, then applied one tuning technique at a time: broadcast joins, salting, Adaptive Query Execution (AQE), partitioning and shuffle-partition tuning. Every variant runs through the same benchmark harness, which records the wall-clock time, Spark's own stage metrics and the join strategy Spark chose. It also checks that every variant returns the same answer.

The short version: broadcasting a small lookup made two joins 7 to 11 times faster, and right-sizing shuffles roughly halved run time. Two of the textbook fixes made things slower on my data, and I explain why below.

![Benchmark report](docs/screenshots/report-overview.png)

## Why this matters

Spark is the default engine for large data work, including in South Africa: banks, insurers, telcos and retailers run it on Databricks, Microsoft Fabric, Synapse or EMR. Those platforms bill by compute time, usually in US dollars, while budgets are in rand. With a weak rand, a job that runs 7 times faster costs about a seventh as much every time it runs. Data engineers are often asked to "make the pipeline faster" without a way to prove what worked. I wanted to practise the skill properly: find the bottleneck from evidence, change one thing, measure it, and be honest when a well-known trick does not pay off.

NYC taxi data is a good stand-in because it is public, large and naturally skewed: a few zones (JFK, Midtown, the Upper East Side) and one payment method (card, about 78% of trips) dominate. That is the same shape as card transactions per merchant, or calls per cell tower. I would have preferred a South African dataset, but I could not find open South African transport or transaction data at this scale.

## Architecture

```mermaid
flowchart LR
    TLC[("NYC TLC open data<br/>monthly Parquet files")] -->|make download| RAW["data/raw<br/>24 monthly files + zone lookup"]
    RAW -->|"make ingest<br/>normalise schema, clean"| FLAT["trips_flat<br/>no partitioning"]
    FLAT --> PART["trips_by_month<br/>partitioned by year/month"]
    FLAT --> BASE["zone_fare_baselines<br/>1 row per zone"]

    subgraph Bench["make bench (local Spark 4.3)"]
        SCEN["scenarios.py<br/>5 questions x 2-4 variants"] --> RUN["runner.py<br/>warm-up + 3 timed runs"]
        RUN -->|job group per run| REST["Spark UI REST API<br/>stage metrics"]
        RUN --> PLAN["final physical plan<br/>join strategy, skew split"]
    end

    FLAT --> SCEN
    PART --> SCEN
    BASE --> SCEN
    RUN --> JSON["results/benchmark_results.json"]
    JSON -->|make report| MD["results/benchmark.md"]
    JSON -->|make report| HTML["results/report.html"]
```

Code layout (`src/taxi_tuning/`):

| Module | Responsibility |
|---|---|
| `config.py` | Settings from environment variables (`.env`) |
| `spark.py` | Builds the local SparkSession, applies runtime SQL settings |
| `download.py` | Downloads the TLC files (resumable, size-checked) |
| `schema.py` | The canonical trip schema and the lookups (zones, payment types) |
| `ingest.py` | Cleaning rules and the two storage layouts |
| `queries.py` | The five business questions as plain DataFrame functions |
| `tuning.py` | Salted join (the one technique Spark does not do for you) |
| `scenarios.py` | Scenario and variant definitions, including the Spark settings each variant runs with |
| `runner.py` | The benchmark harness |
| `metrics.py`, `plans.py` | Stage metrics from the REST API; join strategy from the executed plan |
| `report.py`, `theme.py`, `templates/` | Markdown table and the static HTML report |
| `cli.py` | `taxi-tuning check / download / ingest / bench / report` |

## Tech stack

- PySpark 4.3 in local mode on Java 21 (Temurin)
- Python 3.12 managed with uv; `requests` for downloads and the Spark REST API
- pytest (58 tests, run against a real local Spark session), ruff, mypy in strict mode
- Static HTML report with no JavaScript (ice blue, ocean and aqua green palette; tokens in `theme.py`)

No database, Docker or cloud services are used. All data stays in `data/`, which is gitignored.

## Running it locally

You need Java 17 or 21 on your PATH (`java -version`) and [uv](https://docs.astral.sh/uv/). About 6 GB of free disk space covers the 24-month run.

```bash
make setup    # install dependencies into .venv and create .env from .env.example
make check    # start Spark once and print the settings
```

Pick how much data to use in `.env`. The default is 2023 only. To reproduce my results, set:

```bash
TAXI_MONTHS=2022-01:2023-12   # 24 months, ~1.2 GB download, 75.7 million trips after cleaning
```

Then:

```bash
make data     # download + ingest (about 10 minutes on my laptop)
make bench    # run all five scenarios, 3 timed runs each (about 25 to 40 minutes)
make report   # rebuild results/benchmark.md and results/report.html from the JSON
make test     # 58 tests on small synthetic data (about 1.5 minutes)
make lint     # ruff + mypy
```

While `make bench` runs, the Spark UI at http://localhost:4040 shows every job, tagged with its scenario and variant. You can run one scenario with `uv run taxi-tuning bench --scenario dominant_key_skew --repeats 1`.

## Data

The NYC Taxi and Limousine Commission publishes every yellow cab trip as monthly Parquet files ([TLC trip record data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)). No account is needed. `make download` fetches the months in `TAXI_MONTHS` plus the 265-row taxi zone lookup into `data/raw/`.

`make ingest` then:

1. reads each month on its own and casts it to one schema. The files drift over time: `passenger_count` is a double in some months and a long in others, and `airport_fee` is sometimes `Airport_fee`. Values that cannot be cast become null instead of failing the job;
2. drops rows filed in the wrong month or physically implausible (zero or 200+ mile trips, negative totals, trips over 6 hours or ending before they start, unknown zone ids);
3. writes the same rows twice: `data/trips_flat` (no partitioning) and `data/trips_by_month` (partitioned by pickup year and month, one file per month);
4. writes `data/zone_fare_baselines`, a one-row-per-zone feature table used by the busy-zones scenario.

## The scenarios

Spark 4 already turns AQE on and broadcasts tables under 10 MB by default. To measure what each feature is worth, some baselines switch those off. That is not a straw man: it is how Spark 2.x behaves, and how clusters behave after someone sets `autoBroadcastJoinThreshold=-1` to stop an out-of-memory error. In the two skew scenarios I also switch broadcasting off for the tuned variants, to stand in for a lookup table too big to broadcast, which is the situation where salting and AQE skew handling matter.

| Scenario | Question | Variants |
|---|---|---|
| Broadcast join | Trips and revenue per pickup to dropoff borough pair | sort-merge join, `broadcast()` hint, Spark 4 defaults |
| Skewed join: busy zones | Per pickup zone, trips charged over 3x the zone's typical fare | shuffle join, salted join (16 buckets), AQE skew join |
| Skewed join: one dominant key | Trips, revenue and average tip per payment method | shuffle join, salted join, AQE skew join, `broadcast()` |
| Partitioning and pruning | Daily totals for one month (December 2023) | flat layout, month-partitioned layout |
| Shuffle partitions and AQE | The three busiest hours of the week per zone | 200 partitions, hand-tuned 16, AQE coalescing |

## The benchmark harness

`make bench` (`src/taxi_tuning/runner.py`) treats every variant the same way:

1. reset every Spark setting a variant can change to the Spark 4 default, then apply the variant's overrides;
2. run the query once untimed, to warm the JVM and the OS file cache (in its own job group, so it never pollutes the metrics);
3. run it 3 times, timing `collect()` with a wall clock, and keep the median;
4. tag each run with a Spark job group and read its stage metrics from the Spark UI's REST API: rows scanned, bytes shuffled, task count, and "worst task skew" (the slowest task divided by the median task in the most uneven shuffle stage);
5. read the final physical plan to record which join Spark used and whether AQE split a skewed partition, and hash the result rows so the report can show each variant gave the same answer as the baseline.

## Results

75,742,490 trips (January 2022 to December 2023), Spark 4.3.0 in local mode with 8 logical CPUs (a 4-core Intel i5 MacBook), 8 GB driver memory, Java 21. Median of 3 timed runs after a warm-up run. Every variant returned the same answer as its baseline.

| Scenario | Before | After (fastest) | Before s | After s | Change |
|---|---|---|---:|---:|---|
| Broadcast join | sort_merge_join | spark_defaults | 58.51 | 8.12 | 7.2x faster |
| Skewed join: busy zones | shuffle_join | shuffle_join | 23.58 | 23.58 | baseline was fastest |
| Skewed join: one dominant key | shuffle_join | broadcast_hint | 52.31 | 4.75 | 11.0x faster |
| Partitioning and pruning | flat_layout | flat_layout | 0.70 | 0.70 | baseline was fastest |
| Shuffle partitions and AQE | default_200_partitions | hand_tuned_partitions | 13.46 | 6.04 | 2.2x faster |

Selected variants with the metrics that explain them (the full table is in [`results/benchmark.md`](results/benchmark.md), and an HTML version is in `results/report.html`):

| Scenario / variant | Median s | Shuffle written | Worst task skew | Join used |
|---|---:|---:|---:|---|
| Broadcast: sort_merge_join | 58.51 | 1.4 GB | 77.5x | SortMergeJoin |
| Broadcast: broadcast_hint | 9.06 | 120 KB | 14.5x | BroadcastHashJoin |
| Busy zones: shuffle_join | 23.58 | 732 MB | 260.7x | SortMergeJoin |
| Busy zones: salted_join | 46.04 | 854 MB | 10.6x | SortMergeJoin |
| Busy zones: aqe_skew_join | 27.44 | 732 MB | 1.6x | SortMergeJoin (no split) |
| Dominant key: shuffle_join | 52.31 | 610 MB | 3142.5x | SortMergeJoin |
| Dominant key: salted_join | 37.53 | 621 MB | 512.1x | SortMergeJoin |
| Dominant key: aqe_skew_join | 18.89 | 610 MB | 1.2x | SortMergeJoin (skew split) |
| Dominant key: broadcast_hint | 4.75 | 9 KB | 21.0x | BroadcastHashJoin |
| Pruning: flat_layout | 0.70 | 7 KB | 1.0x | none (3,276,702 rows scanned) |
| Pruning: month_partitions | 0.80 | 5 KB | 1.0x | none (3,256,669 rows scanned) |
| Shuffle: default_200_partitions | 13.46 | 8.8 MB | 3.3x | none |
| Shuffle: hand_tuned_partitions | 6.04 | 6.0 MB | 1.3x | none |
| Shuffle: aqe_coalesce | 6.12 | 7.3 MB | 1.0x | none |

## What I learned

**Broadcasting a small table is the biggest win, and Spark 4 already does it.** The sort-merge join shuffled 1.4 GB of trips so they could meet a 265-row lookup. Broadcasting the lookup removed that shuffle (1.4 GB down to 120 KB) and the query went from 58.5 s to about 8 s. With default settings Spark broadcast it without a hint. So the practical lesson is to check the plan for `SortMergeJoin` against a small table, which usually means someone disabled auto-broadcast or Spark could not estimate the table size.

**Skew only hurts when the hot key is bigger than one core's fair share.** Both skew scenarios have extreme skew ratios. In the busy-zones join, though, the hottest zone (JFK) holds about 5% of trips, less than the 12.5% each of my 8 cores gets anyway. Its 6 s straggler task hides behind the other cores, so there was nothing to fix. Salting made it 2x slower: it adds a hash per row, a bigger shuffle and twice the tasks. AQE correctly decided no partition was skewed enough to split, and the small slowdown is its re-planning overhead plus noise. When one key holds 78% of rows (card payments), one task does most of the work while 7 cores sit idle. There salting helped 1.4x, AQE's automatic skew split helped 2.8x with no code change, and broadcasting the 7-row lookup helped 11x. My takeaway: on Spark 3.2 and later, try AQE before hand-salting, and if the other side is small, broadcast it and the skew problem goes away.

**Partitioning did not help, because the data was already clustered.** I expected the month-partitioned layout to win easily. But the flat files were written month by month, so Parquet's min/max statistics on `pickup_year` and `pickup_month` already let Spark skip the other 23 months' row groups. Both layouts scanned about 3.3 million rows. Partitioning still matters when data is not clustered by the filter column, when a table has thousands of files to list, or when you need to overwrite one month. I would rather report this than arrange the "before" layout so it loses.

**200 shuffle partitions is too many for small aggregates.** The busiest-hours query shuffles only about 9 MB, but the default 200 partitions means 420 tasks of scheduling overhead. Setting 16 by hand and letting AQE coalesce both cut the time from 13.5 s to about 6 s. AQE gets the same result without anyone having to guess a number per query.

**Measure, do not assume.** My first trial run showed the broadcast variants giving a "different answer". It turned out to be a one-cent difference on a revenue sum of about $1.2 billion, caused by adding floats in a different order, so the result hash now compares floats to 9 significant digits. The trial also showed that Spark's input-bytes metric reports about 2.6 MB for 75 million Parquet rows, so I report rows scanned instead. Laptop timings are noisy: treat differences under about 10% as no difference.

## Tests

`make test` runs 58 tests against a real local Spark session on small synthetic data, deliberately skewed (60% of pickups at JFK). They cover:

- schema normalisation and each cleaning rule;
- both layouts and the feature table;
- that every variant of every scenario returns the same rows;
- that the planned joins are what each variant claims (the baseline really is a `SortMergeJoin`, the hint really broadcasts);
- salting correctness;
- stage-metric parsing;
- an end-to-end harness run;
- report rendering, including HTML escaping and the empty state.

## Next steps

- Run the same harness at real "hundreds of millions" scale (`TAXI_MONTHS=2015-01:2019-12`, about 580 million trips) and on a small multi-node cluster, where skew and shuffle costs behave differently from one laptop.
- Add a small-files scenario: thousands of tiny Parquet files against a compacted table.
- Try selective salting (salt only the known hot keys) to see whether it closes the gap with AQE.
- Publish `results/report.html` with GitHub Pages.

See [NEXT_STEPS.md](NEXT_STEPS.md) for what still needs doing by hand.
