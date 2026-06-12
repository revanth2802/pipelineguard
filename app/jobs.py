import asyncio
from datetime import datetime, timezone
from uuid import uuid4

from app.config import Settings
from app.integrations import create_github_issue
from app.models import ControlPlaneJob
from app.service import run_repair, run_scan
from app.storage import Storage


def enqueue_job(
    storage: Storage,
    job_type: str,
    batch_id: str = "",
    payload: dict | None = None,
) -> ControlPlaneJob:
    now = datetime.now(timezone.utc)
    job = ControlPlaneJob(
        id=str(uuid4()),
        created_at=now,
        updated_at=now,
        job_type=job_type,
        status="queued",
        batch_id=batch_id,
        payload=payload or {},
    )
    storage.save_job(job)
    return job


async def execute_job(
    settings: Settings,
    storage: Storage,
    storage_name: str,
    job: ControlPlaneJob,
) -> ControlPlaneJob:
    def set_phase(phase: str) -> None:
        job.payload["phase"] = phase
        job.updated_at = datetime.now(timezone.utc)
        storage.save_job(job)

    job.status = "running"
    job.updated_at = datetime.now(timezone.utc)
    storage.save_job(job)
    try:
        if job.job_type == "scan":
            target = job.batch_id or storage.latest_batch_id()
            if not target:
                raise ValueError("No batch is available to scan")
            report = await run_scan(
                settings,
                storage,
                storage_name,
                target,
                job.payload.get("source_name", "payments-events"),
            )
            job.result = report.model_dump(mode="json")
        elif job.job_type == "repair":
            report = storage.latest_report()
            if not report:
                raise ValueError("No scan report is available to repair")
            execution = run_repair(storage, report)
            job.result = execution.model_dump(mode="json")
        elif job.job_type == "create_issue":
            report = storage.latest_report()
            if not report:
                raise ValueError("No scan report is available for an issue")
            issue = await create_github_issue(settings, report)
            if issue.url:
                storage.update_issue_url(report.id, issue.url)
            job.result = issue.model_dump(mode="json")
        elif job.job_type == "resolve":
            target = job.batch_id or storage.latest_batch_id()
            if not target:
                raise ValueError("No batch is available for the agent")
            set_phase("investigating")
            report = await run_scan(
                settings,
                storage,
                storage_name,
                target,
                job.payload.get("source_name", "payments-events"),
            )
            activity = [
                {
                    "action": "Contract investigation",
                    "status": "completed",
                    "detail": (
                        f"Scanned {report.records_scanned:,} records and found "
                        f"{len(report.issues)} contract failures."
                    ),
                }
            ]
            result: dict = {
                "report": report.model_dump(mode="json"),
                "repair": None,
                "issue": None,
                "activity": activity,
                "outcome": "healthy",
            }
            if report.issues:
                set_phase("containing")
                execution = run_repair(storage, report)
                result["repair"] = execution.model_dump(mode="json")
                result["outcome"] = (
                    "contained"
                    if execution.after_status == "PASSED"
                    else "needs_attention"
                )
                activity.extend(
                    [
                        {
                            "action": "Safety policy",
                            "status": "completed",
                            "detail": (
                                "Approved deterministic casts, normalization, "
                                "exact deduplication, and quarantine rules."
                            ),
                        },
                        {
                            "action": "Containment",
                            "status": "completed",
                            "detail": (
                                f"Released {execution.released_records:,} records and "
                                f"quarantined {execution.quarantined_records:,}."
                            ),
                        },
                        {
                            "action": "Verification",
                            "status": (
                                "completed"
                                if execution.after_status == "PASSED"
                                else "failed"
                            ),
                            "detail": (
                                "Released output passed the contract rescan."
                                if execution.after_status == "PASSED"
                                else "Released output still has contract failures."
                            ),
                        },
                    ]
                )
                set_phase("escalating")
                issue = await create_github_issue(settings, report)
                if issue.url:
                    storage.update_issue_url(report.id, issue.url)
                result["issue"] = issue.model_dump(mode="json")
                activity.append(
                    {
                        "action": "Producer escalation",
                        "status": "completed",
                        "detail": issue.message,
                    }
                )
            else:
                activity.append(
                    {
                        "action": "Release decision",
                        "status": "completed",
                        "detail": "No intervention required; the batch is healthy.",
                    }
                )
            job.result = result
            set_phase("completed")
        job.status = "completed"
    except Exception as exc:
        job.status = "failed"
        job.error = f"{type(exc).__name__}: {exc}"
    job.updated_at = datetime.now(timezone.utc)
    storage.save_job(job)
    return job


async def worker_loop(
    settings: Settings,
    storage: Storage,
    storage_name: str,
    poll_seconds: float = 2.0,
) -> None:
    while True:
        job = storage.next_queued_job()
        if job:
            await execute_job(settings, storage, storage_name, job)
        else:
            await asyncio.sleep(poll_seconds)
