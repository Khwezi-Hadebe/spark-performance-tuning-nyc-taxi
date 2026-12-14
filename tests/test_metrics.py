from taxi_tuning.metrics import StageStats, parse_stage, summarise, task_skew_ratio


def _stage(stage_id: int, tasks: int, shuffle_read: int, median: float, mx: float) -> StageStats:
    return StageStats(stage_id, tasks, 100, shuffle_read, 50, int(median * tasks), median, mx)


def test_parse_stage_reads_rest_api_fields() -> None:
    stage = {
        "stageId": 7,
        "numTasks": 200,
        "inputRecords": 1024,
        "shuffleReadBytes": 2048,
        "shuffleWriteBytes": 512,
        "executorRunTime": 9000,
    }
    summary = {"quantiles": [0.5, 1.0], "executorRunTime": [40.0, 900.0]}
    stats = parse_stage(stage, summary)
    assert stats.num_tasks == 200
    assert stats.shuffle_read_bytes == 2048
    assert stats.skew_ratio == 22.5


def test_parse_stage_copes_without_task_summary() -> None:
    stats = parse_stage({"stageId": 1, "numTasks": 1}, None)
    assert stats.max_task_ms == 0.0
    assert stats.input_rows == 0


def test_skew_ratio_floors_tiny_medians() -> None:
    assert task_skew_ratio(0.0, 5.0) == 5.0


def test_summarise_judges_skew_only_on_multi_task_shuffle_stages() -> None:
    scan = _stage(0, tasks=8, shuffle_read=0, median=10, mx=500)  # not a shuffle stage
    single = _stage(1, tasks=1, shuffle_read=99, median=1, mx=400)  # one task: no skew
    join = _stage(2, tasks=200, shuffle_read=99, median=20, mx=200)
    metrics = summarise([scan, single, join])
    assert metrics.max_skew_ratio == 10.0
    assert metrics.tasks == 209
    assert metrics.input_rows == 300
    assert metrics.shuffle_bytes == 150
    assert metrics.slowest_task_ms == 500


def test_summarise_of_nothing_is_neutral() -> None:
    metrics = summarise([])
    assert metrics.max_skew_ratio == 1.0
    assert metrics.stages == 0
