# Screenshots

Images referenced from the main README. `report-overview.png` and `report-full.png` are generated from the committed
`results/report.html`; the Spark UI shots have to be captured by hand while `make bench` runs
(the UI only exists while the Spark session is alive).

| File | What it shows | How to capture |
|---|---|---|
| `report-overview.png` | Top of the HTML benchmark report: headline speed-ups | Included. Regenerate by opening `results/report.html` in a browser |
| `report-full.png` | The whole HTML report, all five scenarios | Included. Headless Chrome screenshot of `results/report.html` at 1280 px wide |
| `spark-ui-skewed-stage.png` | The dominant-key shuffle join stage: one task running far longer than the rest (Stages tab, Event Timeline and Summary Metrics) | Run `uv run taxi-tuning bench --scenario dominant_key_skew --repeats 1`, open http://localhost:4040, Stages, pick the long stage of `dominant_key_skew.shuffle_join.0` |
| `spark-ui-aqe-skew-plan.png` | SQL tab plan for `aqe_skew_join` showing `SortMergeJoin(skew=true)` | Same run, SQL / DataFrame tab, open the query for `aqe_skew_join` |
| `spark-ui-broadcast-plan.png` | SQL tab plan with `BroadcastHashJoin` and no Exchange on the trips side | `uv run taxi-tuning bench --scenario broadcast_join --repeats 1` |
| `spark-ui-partition-pruning.png` | Scan node for `month_partitions` showing `PartitionFilters` and "number of files read" | `uv run taxi-tuning bench --scenario partition_pruning --repeats 1` |
