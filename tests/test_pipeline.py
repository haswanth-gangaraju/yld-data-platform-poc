"""Tests for the pipeline orchestration module."""
import pytest
from src.pipeline import (
    PipelineOrchestrator,
    PipelineTask,
    PipelineMode,
    TaskStatus,
    build_standard_ingestion_dag,
)


def _simple_executors():
    return {
        "extract_source": lambda: {"rows": 100},
        "validate_schema": lambda: {"valid": True},
        "load_staging": lambda: {"loaded": 100},
        "transform_intermediate": lambda: {"transformed": 100},
        "load_mart": lambda: {"written": 100},
        "refresh_observability": lambda: {"slos_updated": 1},
    }


# --- PipelineTask ---

def test_task_starts_pending():
    t = PipelineTask("t1", "desc")
    assert t.status == TaskStatus.PENDING


def test_task_start():
    t = PipelineTask("t1", "desc")
    t.start()
    assert t.status == TaskStatus.RUNNING
    assert t.started_at is not None


def test_task_succeed():
    t = PipelineTask("t1", "desc")
    t.start()
    t.succeed({"rows": 50})
    assert t.status == TaskStatus.SUCCESS
    assert t.result == {"rows": 50}


def test_task_fail():
    t = PipelineTask("t1", "desc")
    t.fail("timeout")
    assert t.status == TaskStatus.FAILED
    assert "timeout" in t.error


def test_task_skip():
    t = PipelineTask("t1", "desc")
    t.skip("upstream_failed")
    assert t.status == TaskStatus.UPSTREAM_FAILED


def test_task_duration():
    t = PipelineTask("t1", "desc")
    t.start()
    t.succeed()
    assert t.duration_seconds is not None
    assert t.duration_seconds >= 0


def test_task_to_dict_keys():
    t = PipelineTask("t1", "Extract", upstream_ids=["u1"])
    d = t.to_dict()
    assert "task_id" in d
    assert "status" in d
    assert "upstream_ids" in d


# --- PipelineRun execution ---

def test_run_all_tasks_succeed():
    orch = PipelineOrchestrator()
    run = build_standard_ingestion_dag(orch, client="test_client")
    success = run.execute(_simple_executors())
    assert success is True
    assert len(run.succeeded_tasks) == 6


def test_run_upstream_failure_cascades():
    orch = PipelineOrchestrator()
    run = build_standard_ingestion_dag(orch, client="test_client")
    executors = _simple_executors()
    executors["extract_source"] = lambda: (_ for _ in ()).throw(RuntimeError("source down"))
    run.execute(executors)
    assert "extract_source" in run.failed_tasks
    # downstream tasks should be skipped
    assert len(run.skipped_tasks) > 0


def test_run_partial_failure_shows_skipped():
    orch = PipelineOrchestrator()
    run = build_standard_ingestion_dag(orch, client="acme")
    executors = _simple_executors()
    executors["validate_schema"] = lambda: (_ for _ in ()).throw(ValueError("schema mismatch"))
    run.execute(executors)
    assert "validate_schema" in run.failed_tasks
    assert "load_staging" in run.skipped_tasks


def test_run_logs_populated():
    orch = PipelineOrchestrator()
    run = build_standard_ingestion_dag(orch, client="acme")
    run.execute(_simple_executors())
    assert len(run._logs) > 0


def test_run_summary_keys():
    orch = PipelineOrchestrator()
    run = build_standard_ingestion_dag(orch, client="acme")
    run.execute(_simple_executors())
    s = run.summary()
    assert "dag_id" in s
    assert "succeeded" in s
    assert "failed" in s
    assert "duration_seconds" in s


def test_run_duration_after_execute():
    orch = PipelineOrchestrator()
    run = build_standard_ingestion_dag(orch, client="acme")
    run.execute(_simple_executors())
    assert run.duration_seconds is not None
    assert run.duration_seconds >= 0


# --- PipelineOrchestrator ---

def test_orchestrator_creates_runs():
    orch = PipelineOrchestrator()
    r1 = orch.create_run("dag1", PipelineMode.BATCH, "client_a")
    r2 = orch.create_run("dag2", PipelineMode.MICRO_BATCH, "client_b")
    assert r1.run_id != r2.run_id


def test_orchestrator_get_runs_for_client():
    orch = PipelineOrchestrator()
    orch.create_run("dag1", PipelineMode.BATCH, "acme")
    orch.create_run("dag2", PipelineMode.BATCH, "globex")
    orch.create_run("dag3", PipelineMode.BATCH, "acme")
    acme_runs = orch.get_runs_for_client("acme")
    assert len(acme_runs) == 2


def test_orchestrator_run_stats():
    orch = PipelineOrchestrator()
    run = build_standard_ingestion_dag(orch, client="acme")
    run.execute(_simple_executors())
    stats = orch.run_stats()
    assert stats["total_runs"] == 1
    assert stats["fully_successful"] == 1
    assert stats["success_rate_pct"] == 100.0


def test_orchestrator_failed_runs():
    orch = PipelineOrchestrator()
    run = build_standard_ingestion_dag(orch, client="acme")
    execs = _simple_executors()
    execs["extract_source"] = lambda: (_ for _ in ()).throw(RuntimeError("err"))
    run.execute(execs)
    assert len(orch.get_failed_runs()) == 1


def test_build_standard_dag_has_six_tasks():
    orch = PipelineOrchestrator()
    run = build_standard_ingestion_dag(orch, client="test")
    assert len(run.tasks) == 6


def test_run_mode_is_batch():
    orch = PipelineOrchestrator()
    run = build_standard_ingestion_dag(orch, client="test")
    assert run.mode == PipelineMode.BATCH
