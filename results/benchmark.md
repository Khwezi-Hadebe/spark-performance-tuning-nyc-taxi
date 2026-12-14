# Benchmark results

75,742,490 trips (2022-01 to 2023-12), Spark 4.3.0 on local[*], 8 logical CPUs, driver memory 8g, Java 21.0.13.1, Darwin x86_64. Median of 3 timed runs after one warm-up run. Generated 2026-12-14 08:08 UTC.

## Before and after

| Scenario | Before (baseline) | After (fastest) | Before s | After s | Change |
|---|---|---|---:|---:|---|
| Broadcast join | sort_merge_join | spark_defaults | 58.51 | 8.12 | 7.2x faster |
| Skewed join: busy zones | shuffle_join | shuffle_join | 23.58 | 23.58 | baseline was fastest |
| Skewed join: one dominant key | shuffle_join | broadcast_hint | 52.31 | 4.75 | 11.0x faster |
| Partitioning and pruning | flat_layout | flat_layout | 0.70 | 0.70 | baseline was fastest |
| Shuffle partitions and AQE coalescing | default_200_partitions | hand_tuned_partitions | 13.46 | 6.04 | 2.2x faster |

## Every variant

Worst task skew is the slowest task divided by the median task in the most uneven shuffle stage (1.0x means perfectly even). Same answer compares a hash of each variant's result rows with the baseline's.

### Broadcast join

Trips and revenue for every pickup borough to dropoff borough pair.

| Variant | Median s | vs baseline | Join | Rows scanned | Shuffle written | Tasks | Worst task skew | Same answer |
|---|---:|---|---|---:|---:|---:|---:|---|
| sort_merge_join | 58.51 | about the same | SortMergeJoin | 75,742,756 | 1.4 GB | 622 | 77.5x | yes |
| broadcast_hint | 9.06 | 6.5x faster | BroadcastHashJoin | 75,742,756 | 120.3 KB | 222 | 14.5x | yes |
| spark_defaults | 8.12 | 7.2x faster | BroadcastHashJoin | 75,742,756 | 120.3 KB | 23 | 1.0x | yes |

### Skewed join: busy zones

Per pickup zone, trips charged more than 3x the zone's typical fare.

| Variant | Median s | vs baseline | Join | Rows scanned | Shuffle written | Tasks | Worst task skew | Same answer |
|---|---:|---|---|---:|---:|---:|---:|---|
| shuffle_join | 23.58 | about the same | SortMergeJoin | 75,742,753 | 731.7 MB | 222 | 260.7x | yes |
| salted_join | 46.04 | 2.0x slower | SortMergeJoin | 75,744,610 | 853.9 MB | 429 | 10.6x | yes |
| aqe_skew_join | 27.44 | 1.2x slower | SortMergeJoin | 75,742,753 | 731.7 MB | 38 | 1.6x | yes |

### Skewed join: one dominant key

Trips, revenue and average tip per payment method.

| Variant | Median s | vs baseline | Join | Rows scanned | Shuffle written | Tasks | Worst task skew | Same answer |
|---|---:|---|---|---:|---:|---:|---:|---|
| shuffle_join | 52.31 | about the same | SortMergeJoin | 75,742,490 | 610.3 MB | 428 | 3142.5x | yes |
| salted_join | 37.53 | 1.4x faster | SortMergeJoin | 75,742,618 | 621.4 MB | 484 | 512.1x | yes |
| aqe_skew_join | 18.89 | 2.8x faster | SortMergeJoin (skew split) | 75,742,490 | 610.3 MB | 45 | 1.2x | yes |
| broadcast_hint | 4.75 | 11.0x faster | BroadcastHashJoin | 75,742,490 | 9.1 KB | 228 | 21.0x | yes |

### Partitioning and pruning

Daily trips, revenue and tip rate for a single month.

| Variant | Median s | vs baseline | Join | Rows scanned | Shuffle written | Tasks | Worst task skew | Same answer |
|---|---:|---|---|---:|---:|---:|---:|---|
| flat_layout | 0.70 | about the same | none | 3,276,702 | 7.4 KB | 23 | 1.0x | yes |
| month_partitions | 0.80 | 1.1x slower | none | 3,256,669 | 4.9 KB | 12 | 1.0x | yes |

### Shuffle partitions and AQE coalescing

The three busiest hours of the week for every pickup zone.

| Variant | Median s | vs baseline | Join | Rows scanned | Shuffle written | Tasks | Worst task skew | Same answer |
|---|---:|---|---|---:|---:|---:|---:|---|
| default_200_partitions | 13.46 | about the same | none | 75,742,490 | 8.8 MB | 420 | 3.3x | yes |
| hand_tuned_partitions | 6.04 | 2.2x faster | none | 75,742,490 | 6.0 MB | 52 | 1.3x | yes |
| aqe_coalesce | 6.12 | 2.2x faster | none | 75,742,490 | 7.3 MB | 28 | 1.0x | yes |
