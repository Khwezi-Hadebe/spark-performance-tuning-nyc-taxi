# Next steps (by hand)

Everything in this project runs locally with public data, so there are no accounts, keys or cloud resources to set up. What is left is pushing, capturing screenshots, and a few things worth knowing.

## 1. Push the commits

The repository has five milestone commits on `main`, nothing pushed yet. Push them one at a time if you want them to land as separate pushes:

```bash
git log --oneline            # oldest at the bottom
git push origin <sha>:refs/heads/main   # repeat for each commit, oldest first
```

## 2. Check it runs on a fresh clone

```bash
java -version                # needs Java 17 or 21 (Temurin 21 is installed on this Mac)
make setup                   # creates .venv and .env
# edit .env: TAXI_MONTHS=2022-01:2023-12 reproduces my results (~1.2 GB download)
make data                    # about 10 minutes on my laptop
make test lint
make bench                   # about 40 minutes for all five scenarios with 3 repeats
```

If you run on a smaller range (for example `TAXI_MONTHS=2023-01:2023-03`), the numbers will differ from the committed `results/`. `make bench` overwrites `results/`, so commit or discard the new numbers deliberately.

## 3. Screenshots to capture

See `docs/screenshots/README.md` for the full list and how to capture each one. `report-overview.png` is already included. The Spark UI shots are worth taking because interviewers like seeing the straggler task and the `SortMergeJoin(skew=true)` plan for themselves:

- `spark-ui-skewed-stage.png`: the Event Timeline of the dominant-key shuffle join, one long bar
- `spark-ui-aqe-skew-plan.png`: the SQL tab plan with `SortMergeJoin(skew=true)`
- `spark-ui-broadcast-plan.png`: the SQL tab plan with `BroadcastHashJoin`
- `spark-ui-partition-pruning.png`: the scan node showing `PartitionFilters`

The Spark UI only exists while a session is running, so start a single scenario (`uv run taxi-tuning bench --scenario dominant_key_skew --repeats 1`) and open http://localhost:4040 while it runs.

## 4. Things I could not verify

- **The "hundreds of millions of rows" scale.** I ran 24 months (75.7 million trips) because that is what one laptop handles in reasonable time. The code accepts any range: `TAXI_MONTHS=2015-01:2019-12` is roughly 580 million trips and about 9 GB of downloads. I have not run that, so I do not know how long it takes on this Mac or whether 8 GB of driver memory is enough. I would expect the skew results in particular to change, because the hot partitions grow while the core count stays at 8.
- **A real cluster.** Everything ran in Spark local mode (one JVM, 8 threads). Skew handling and shuffle tuning behave differently with many executors, network shuffles and spill. Running the same harness on Databricks Community Edition or an EMR cluster is the obvious next experiment, but needs an account, so I did not do it.
- **Timing noise.** Medians of three runs on a laptop that was doing other things. Differences under about 10% should be read as "no real difference".
- **Fonts in the HTML report.** `results/report.html` loads Inter and Space Grotesk from Google Fonts when opened online and falls back to system fonts offline.

## 5. Optional polish

- Publish `results/report.html` with GitHub Pages so the README can link to a live page.
- Add a sixth scenario for the small-files problem (thousands of tiny Parquet files versus a compacted table).
