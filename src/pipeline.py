"""
Data pipeline orchestration module.

Simulates DAG-based batch and micro-batch pipeline patterns used in
multi-client consultancy data platforms (Airflow/Dagster concepts).
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Callable, Dict, List, Optional


class TaskStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"
    UPSTREAM_FAILED = "upstream_failed"


class PipelineMode(str, Enum):
    BATCH = "batch"
    MICRO_BATCH = "micro_batch"
    STREAMING = "streaming"


@dataclass
class PipelineTask:
    """A single unit of work within a DAG pipeline."""

    task_id: str
    description: str
    upstream_ids: List[str] = field(default_factory=list)
    status: TaskStatus = TaskStatus.PENDING
    started_at: Optional[float] = None
    completed_at: Optional[float] = None
    error: Optional[str] = None
    result: Optional[dict] = None

    def start(self) -> None:
        self.status = TaskStatus.RUNNING
        self.started_at = time.time()

    def succeed(self, result: Optional[dict] = None) -> None:
        self.status = TaskStatus.SUCCESS
        self.completed_at = time.time()
        self.result = result or {}

    def fail(self, error: str) -> None:
        self.status = TaskStatus.FAILED
        self.completed_at = time.time()
        self.error = error

    def skip(self, reason: str = "upstream_failed") -> None:
        self.status = TaskStatus.UPSTREAM_FAILED
        self.error = reason

    @property
    def duration_seconds(self) -> Optional[float]:
        if self.started_at and self.completed_at:
            return round(self.completed_at - self.started_at, 3)
        return None

    def to_dict(self) -> dict:
        return {
            "task_id": self.task_id,
            "description": self.description,
            "status": self.status.value,
            "upstream_ids": self.upstream_ids,
            "duration_seconds": self.duration_seconds,
            "error": self.error,
        }


@dataclass
class PipelineRun:
    """Represents a single execution of a DAG pipeline."""

    dag_id: str
    run_id: str
    mode: PipelineMode
    client: str
    tasks: Dict[str, PipelineTask] = field(default_factory=dict)
    started_at: Optional[float] = None
    completed_at: Optional[float] = None
    _logs: List[str] = field(default_factory=list)

    def add_task(self, task: PipelineTask) -> None:
        self.tasks[task.task_id] = task

    def log(self, msg: str) -> None:
        ts = datetime.utcnow().strftime("%H:%M:%S")
        self._logs.append(f"[{ts}] {msg}")

    def get_task(self, task_id: str) -> Optional[PipelineTask]:
        return self.tasks.get(task_id)

    def _upstreams_succeeded(self, task: PipelineTask) -> bool:
        return all(
            self.tasks[uid].status == TaskStatus.SUCCESS
            for uid in task.upstream_ids
            if uid in self.tasks
        )

    def _upstreams_failed(self, task: PipelineTask) -> bool:
        return any(
            self.tasks[uid].status in (TaskStatus.FAILED, TaskStatus.UPSTREAM_FAILED)
            for uid in task.upstream_ids
            if uid in self.tasks
        )

    def execute(self, executors: Dict[str, Callable[[], dict]]) -> bool:
        """Run the DAG respecting upstream dependencies."""
        self.started_at = time.time()
        self.log(f"Pipeline {self.dag_id} started (mode={self.mode.value}, client={self.client})")

        # Simple topological execution: iterate until all tasks settled
        max_rounds = len(self.tasks) + 1
        for _ in range(max_rounds):
            all_settled = True
            for task_id, task in self.tasks.items():
                if task.status != TaskStatus.PENDING:
                    continue
                all_settled = False

                if self._upstreams_failed(task):
                    task.skip()
                    self.log(f"SKIP {task_id}: upstream failed")
                    continue

                if not self._upstreams_succeeded(task):
                    continue  # wait for upstreams

                # Ready to run
                task.start()
                self.log(f"START {task_id}")
                try:
                    fn = executors.get(task_id, lambda: {})
                    result = fn()
                    task.succeed(result)
                    self.log(f"SUCCESS {task_id}")
                except Exception as exc:
                    task.fail(str(exc))
                    self.log(f"FAILED {task_id}: {exc}")

            if all_settled:
                break

        self.completed_at = time.time()
        success = all(
            t.status == TaskStatus.SUCCESS
            for t in self.tasks.values()
        )
        self.log(f"Pipeline {'COMPLETE' if success else 'PARTIAL/FAILED'}")
        return success

    @property
    def succeeded_tasks(self) -> List[str]:
        return [tid for tid, t in self.tasks.items() if t.status == TaskStatus.SUCCESS]

    @property
    def failed_tasks(self) -> List[str]:
        return [tid for tid, t in self.tasks.items() if t.status == TaskStatus.FAILED]

    @property
    def skipped_tasks(self) -> List[str]:
        return [tid for tid, t in self.tasks.items() if t.status == TaskStatus.UPSTREAM_FAILED]

    @property
    def duration_seconds(self) -> Optional[float]:
        if self.started_at and self.completed_at:
            return round(self.completed_at - self.started_at, 3)
        return None

    def summary(self) -> dict:
        return {
            "dag_id": self.dag_id,
            "run_id": self.run_id,
            "mode": self.mode.value,
            "client": self.client,
            "total_tasks": len(self.tasks),
            "succeeded": len(self.succeeded_tasks),
            "failed": len(self.failed_tasks),
            "skipped": len(self.skipped_tasks),
            "duration_seconds": self.duration_seconds,
            "logs": self._logs,
        }


class PipelineOrchestrator:
    """Manages multiple pipeline DAGs across clients."""

    def __init__(self) -> None:
        self._runs: List[PipelineRun] = []
        self._run_counter: int = 0

    def create_run(self, dag_id: str, mode: PipelineMode, client: str) -> PipelineRun:
        self._run_counter += 1
        run_id = f"run-{self._run_counter:04d}"
        run = PipelineRun(dag_id=dag_id, run_id=run_id, mode=mode, client=client)
        self._runs.append(run)
        return run

    def get_runs_for_client(self, client: str) -> List[PipelineRun]:
        return [r for r in self._runs if r.client == client]

    def get_failed_runs(self) -> List[PipelineRun]:
        return [
            r for r in self._runs
            if any(t.status == TaskStatus.FAILED for t in r.tasks.values())
        ]

    def run_stats(self) -> dict:
        total = len(self._runs)
        fully_successful = sum(
            1 for r in self._runs
            if all(t.status == TaskStatus.SUCCESS for t in r.tasks.values())
        )
        return {
            "total_runs": total,
            "fully_successful": fully_successful,
            "success_rate_pct": round(fully_successful / total * 100, 1) if total else 0.0,
        }


def build_standard_ingestion_dag(orchestrator: PipelineOrchestrator, client: str) -> PipelineRun:
    """Build a standard 3-layer ingestion DAG: extract → validate → load."""
    run = orchestrator.create_run(
        dag_id="standard_ingestion",
        mode=PipelineMode.BATCH,
        client=client,
    )
    run.add_task(PipelineTask("extract_source", "Extract raw data from source systems", upstream_ids=[]))
    run.add_task(PipelineTask("validate_schema", "Validate schema contracts on raw data", upstream_ids=["extract_source"]))
    run.add_task(PipelineTask("load_staging", "Load validated data into staging layer", upstream_ids=["validate_schema"]))
    run.add_task(PipelineTask("transform_intermediate", "Apply intermediate dbt transformations", upstream_ids=["load_staging"]))
    run.add_task(PipelineTask("load_mart", "Materialise final mart layer", upstream_ids=["transform_intermediate"]))
    run.add_task(PipelineTask("refresh_observability", "Update freshness SLOs and row-count assertions", upstream_ids=["load_mart"]))
    return run
