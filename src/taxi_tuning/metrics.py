"""Stage metrics for one benchmark run, read from Spark's monitoring REST API.

Wall-clock time says whether a change helped. These metrics say why: how many rows
were scanned, how much data was shuffled, and how uneven the tasks were (skew).

Rows rather than bytes are reported for input, because Spark's input-bytes metric
under-counts what the vectorised Parquet reader reads (2.6 MB for 75 million rows in
my runs), while the input-records count is exact.

Docs: https://spark.apache.org/docs/latest/monitoring.html#rest-api
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any

import requests
from pyspark import SparkContext

FINISHED_STATUSES = {"COMPLETE", "SKIPPED", "FAILED"}
REST_TIMEOUT_SECONDS = 10
# The UI's listener updates asynchronously, so metrics can lag the action by a moment.
WAIT_FOR_STAGES_SECONDS = 10.0


@dataclass(frozen=True)
class StageStats:
    stage_id: int
    num_tasks: int
    input_rows: int
    shuffle_read_bytes: int
    shuffle_write_bytes: int
    executor_run_ms: int
    median_task_ms: float
    max_task_ms: float

    @property
    def skew_ratio(self) -> float:
        """Slowest task divided by the median task. 1.0 means perfectly even."""
        return task_skew_ratio(self.median_task_ms, self.max_task_ms)


@dataclass(frozen=True)
class RunMetrics:
    """Totals over every stage a run used, plus the worst skew of any shuffle stage."""

    stages: int
    tasks: int
    input_rows: int
    shuffle_bytes: int
    max_skew_ratio: float
    slowest_task_ms: float


def task_skew_ratio(median_ms: float, max_ms: float) -> float:
    # Sub-millisecond medians make the ratio meaningless, so floor the denominator.
    return round(max_ms / max(median_ms, 1.0), 1)


def parse_stage(stage: dict[str, Any], task_summary: dict[str, Any] | None) -> StageStats:
    """Build StageStats from the REST API's stage JSON and its taskSummary JSON.

    taskSummary is requested with quantiles 0.5 and 1.0, so index 0 is the median
    and index 1 the maximum.
    """
    run_times = (task_summary or {}).get("executorRunTime") or [0.0, 0.0]
    return StageStats(
        stage_id=int(stage["stageId"]),
        num_tasks=int(stage["numTasks"]),
        input_rows=int(stage.get("inputRecords", 0)),
        shuffle_read_bytes=int(stage.get("shuffleReadBytes", 0)),
        shuffle_write_bytes=int(stage.get("shuffleWriteBytes", 0)),
        executor_run_ms=int(stage.get("executorRunTime", 0)),
        median_task_ms=float(run_times[0]),
        max_task_ms=float(run_times[1]),
    )


def summarise(stages: list[StageStats]) -> RunMetrics:
    """Roll stage stats up into one line for the results table.

    Skew is only judged on stages that read shuffle data and ran more than one task:
    that is where a hot key shows up as one task doing most of the work.
    """
    shuffle_stages = [s for s in stages if s.shuffle_read_bytes > 0 and s.num_tasks > 1]
    worst = max(shuffle_stages, key=lambda s: s.skew_ratio, default=None)
    return RunMetrics(
        stages=len(stages),
        tasks=sum(s.num_tasks for s in stages),
        input_rows=sum(s.input_rows for s in stages),
        shuffle_bytes=sum(s.shuffle_write_bytes for s in stages),
        max_skew_ratio=worst.skew_ratio if worst else 1.0,
        slowest_task_ms=max((s.max_task_ms for s in stages), default=0.0),
    )


class StageMetricsClient:
    """Fetches metrics for the stages of the jobs run under one job group."""

    def __init__(self, sc: SparkContext) -> None:
        if not sc.uiWebUrl:
            raise RuntimeError("the Spark UI is disabled, so stage metrics are unavailable")
        self._sc = sc
        self._base = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}"
        self._http = requests.Session()

    def stage_ids_for_group(self, job_group: str) -> list[int]:
        tracker = self._sc.statusTracker()
        stage_ids: set[int] = set()
        for job_id in tracker.getJobIdsForGroup(job_group):
            info = tracker.getJobInfo(job_id)
            if info is not None:
                stage_ids.update(info.stageIds)
        return sorted(stage_ids)

    def _get(self, path: str, **params: str) -> Any:
        response = self._http.get(
            f"{self._base}{path}", params=params, timeout=REST_TIMEOUT_SECONDS
        )
        if response.status_code == 404:
            return None
        response.raise_for_status()
        return response.json()

    def _finished_attempt(self, stage_id: int) -> dict[str, Any] | None:
        """The latest attempt of a stage once it has finished, waiting briefly if needed."""
        deadline = time.monotonic() + WAIT_FOR_STAGES_SECONDS
        while True:
            attempts: list[dict[str, Any]] = self._get(f"/stages/{stage_id}") or []
            latest = max(attempts, key=lambda a: a["attemptId"], default=None)
            finished = latest is None or latest["status"] in FINISHED_STATUSES
            if finished or time.monotonic() > deadline:
                return latest
            time.sleep(0.2)

    def collect(self, job_group: str) -> RunMetrics:
        stats: list[StageStats] = []
        for stage_id in self.stage_ids_for_group(job_group):
            stage = self._finished_attempt(stage_id)
            if stage is None or stage["status"] != "COMPLETE":
                continue  # skipped stages reused earlier shuffle output: no work done
            summary = self._get(
                f"/stages/{stage_id}/{stage['attemptId']}/taskSummary", quantiles="0.5,1.0"
            )
            stats.append(parse_stage(stage, summary))
        return summarise(stats)
