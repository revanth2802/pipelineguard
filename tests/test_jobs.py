import asyncio

from app.config import Settings
from app.jobs import enqueue_job, execute_job
from app.seed import generate_batch
from app.storage import SQLiteStorage


def test_scan_job_runs_through_shared_queue(tmp_path) -> None:
    storage = SQLiteStorage(str(tmp_path / "jobs.db"))
    storage.save_batch("batch_job", "payments-events", generate_batch("good", 20))
    job = enqueue_job(storage, "scan", "batch_job")

    assert storage.next_queued_job().id == job.id

    completed = asyncio.run(
        execute_job(
            Settings(_env_file=None),
            storage,
            "SQLite test",
            job,
        )
    )

    assert completed.status == "completed"
    assert completed.result["status"] == "PASSED"
    assert storage.get_job(job.id).status == "completed"


def test_failed_job_retains_error_for_inspection(tmp_path) -> None:
    storage = SQLiteStorage(str(tmp_path / "failed-jobs.db"))
    job = enqueue_job(storage, "scan", "missing_batch")

    failed = asyncio.run(
        execute_job(
            Settings(_env_file=None),
            storage,
            "SQLite test",
            job,
        )
    )

    assert failed.status == "failed"
    assert "not found" in failed.error
    assert storage.recent_jobs()[0].id == job.id


def test_resolve_is_a_supported_job_type(tmp_path) -> None:
    storage = SQLiteStorage(str(tmp_path / "resolve-jobs.db"))
    job = enqueue_job(storage, "resolve", "batch_123")

    assert job.job_type == "resolve"
    assert storage.get_job(job.id).job_type == "resolve"


def test_resolve_job_completes_agent_loop_for_healthy_batch(tmp_path) -> None:
    storage = SQLiteStorage(str(tmp_path / "resolve-loop.db"))
    storage.save_batch("batch_healthy", "payments-events", generate_batch("good", 20))
    job = enqueue_job(storage, "resolve", "batch_healthy")

    completed = asyncio.run(
        execute_job(
            Settings(_env_file=None),
            storage,
            "SQLite test",
            job,
        )
    )

    assert completed.status == "completed"
    assert completed.result["outcome"] == "healthy"
    assert completed.result["report"]["status"] == "PASSED"
    assert completed.result["repair"] is None
    assert completed.result["activity"][-1]["action"] == "Release decision"
