from datetime import datetime, timezone
from typing import Any

from fastapi import BackgroundTasks, Body, FastAPI, HTTPException

from app.config import get_settings
from app.integrations import create_github_issue, trigger_airbyte_sync
from app.ingestion import adapt_records
from app.jobs import enqueue_job, execute_job
from app.models import (
    BatchSummary,
    ControlPlaneJob,
    IngestBatchRequest,
    IssueResult,
    RepairExecution,
    ScanReport,
)
from app.seed import generate_batch
from app.service import run_repair, run_scan
from app.storage import create_storage


settings = get_settings()
storage, storage_name = create_storage(settings)

app = FastAPI(
    title="PipelineGuard",
    description="AI data reliability control plane",
    version="1.0.0",
)


def run_locally_in_background(
    background_tasks: BackgroundTasks,
    job: ControlPlaneJob,
) -> None:
    if settings.app_env != "production":
        background_tasks.add_task(
            execute_job,
            settings,
            storage,
            storage_name,
            job,
        )


@app.get("/", include_in_schema=False)
def api_root() -> dict[str, str]:
    return {
        "service": "PipelineGuard API",
        "status": "ok",
        "docs": "/docs",
        "ui": "Run streamlit_app.py on port 8501",
    }


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "service": "PipelineGuard", "storage": storage_name}


@app.get("/api/integrations")
def integrations() -> dict[str, dict[str, str | bool]]:
    return {
        "airbyte": {
            "connected": settings.airbyte_enabled,
            "role": "Ingestion",
        },
        "clickhouse": {
            "connected": settings.clickhouse_enabled and storage_name == "ClickHouse",
            "role": "Quality analytics",
        },
        "langfuse": {
            "connected": settings.langfuse_enabled,
            "role": "Agent traces",
        },
        "composio": {
            "connected": settings.composio_enabled,
            "role": "GitHub action",
        },
        "render": {"connected": settings.app_env == "production", "role": "Deployment"},
        "openui": {"connected": False, "role": "Design prompt ready"},
    }


async def seed(scenario: str) -> BatchSummary:
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    batch_id = f"batch_{timestamp}_{scenario}"
    await trigger_airbyte_sync(settings)
    events = generate_batch(scenario)
    source_name = (
        "checkout-payment-events"
        if scenario == "showcase"
        else "payments-events"
    )
    storage.save_batch(batch_id, source_name, events)
    return BatchSummary(
        batch_id=batch_id,
        source_name=source_name,
        records=len(events),
        scenario=scenario,
    )


def ingest_records(
    records: list[dict],
    source_name: str,
    source_format: str,
    scenario: str,
) -> BatchSummary:
    try:
        events, detected_format = adapt_records(records, source_format)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    batch_id = f"batch_{timestamp}_{detected_format}"
    storage.save_batch(batch_id, source_name, events)
    return BatchSummary(
        batch_id=batch_id,
        source_name=source_name,
        records=len(events),
        scenario=scenario,
    )


@app.post("/api/ingest", response_model=BatchSummary)
def ingest_batch(request: IngestBatchRequest) -> BatchSummary:
    return ingest_records(
        request.records,
        request.source_name,
        request.source_format,
        "upload",
    )


@app.post("/api/webhooks/stripe", response_model=BatchSummary)
def ingest_stripe_webhook(
    payload: Any = Body(...),
) -> BatchSummary:
    records = payload if isinstance(payload, list) else [payload]
    return ingest_records(
        records,
        "stripe-checkout-events",
        "stripe",
        "webhook",
    )


@app.post("/api/seed/good", response_model=BatchSummary)
async def seed_good() -> BatchSummary:
    return await seed("good")


@app.post("/api/seed/bad", response_model=BatchSummary)
async def seed_bad() -> BatchSummary:
    return await seed("bad")


@app.post("/api/seed/showcase", response_model=BatchSummary)
async def seed_showcase() -> BatchSummary:
    return await seed("showcase")


@app.post("/api/scan", response_model=ScanReport)
async def scan(batch_id: str | None = None) -> ScanReport:
    target = batch_id or storage.latest_batch_id()
    if not target:
        raise HTTPException(status_code=404, detail="Seed a batch before scanning.")
    try:
        return await run_scan(settings, storage, storage_name, target)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.get("/api/reports/latest", response_model=ScanReport)
def latest_report() -> ScanReport:
    report = storage.latest_report()
    if not report:
        raise HTTPException(status_code=404, detail="No scan report exists yet.")
    return report


@app.post("/api/create-issue", response_model=IssueResult)
async def create_issue() -> IssueResult:
    report = storage.latest_report()
    if not report:
        raise HTTPException(status_code=404, detail="Run a scan before creating an issue.")
    result = await create_github_issue(settings, report)
    if result.url:
        storage.update_issue_url(report.id, result.url)
    return result


@app.post("/api/repair", response_model=RepairExecution)
def repair() -> RepairExecution:
    report = storage.latest_report()
    if not report:
        raise HTTPException(status_code=404, detail="Run a scan before repairing.")
    try:
        return run_repair(storage, report)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/jobs/scan", response_model=ControlPlaneJob)
def queue_scan(
    background_tasks: BackgroundTasks,
    batch_id: str | None = None,
    source_name: str = "payments-events",
) -> ControlPlaneJob:
    target = batch_id or storage.latest_batch_id()
    if not target:
        raise HTTPException(status_code=404, detail="No batch is available to scan.")
    job = enqueue_job(
        storage,
        "scan",
        target,
        {"source_name": source_name},
    )
    run_locally_in_background(background_tasks, job)
    return job


@app.post("/api/jobs/repair", response_model=ControlPlaneJob)
def queue_repair(background_tasks: BackgroundTasks) -> ControlPlaneJob:
    if not storage.latest_report():
        raise HTTPException(status_code=404, detail="Run a scan before repairing.")
    job = enqueue_job(storage, "repair")
    run_locally_in_background(background_tasks, job)
    return job


@app.post("/api/jobs/create-issue", response_model=ControlPlaneJob)
def queue_issue(background_tasks: BackgroundTasks) -> ControlPlaneJob:
    if not storage.latest_report():
        raise HTTPException(status_code=404, detail="Run a scan before creating an issue.")
    job = enqueue_job(storage, "create_issue")
    run_locally_in_background(background_tasks, job)
    return job


@app.post("/api/jobs/resolve", response_model=ControlPlaneJob)
def queue_agent_resolution(
    background_tasks: BackgroundTasks,
    batch_id: str | None = None,
    source_name: str = "payments-events",
) -> ControlPlaneJob:
    target = batch_id or storage.latest_batch_id()
    if not target:
        raise HTTPException(status_code=404, detail="No batch is available to resolve.")
    job = enqueue_job(
        storage,
        "resolve",
        target,
        {"source_name": source_name},
    )
    run_locally_in_background(background_tasks, job)
    return job


@app.get("/api/jobs/{job_id}", response_model=ControlPlaneJob)
def get_job(job_id: str) -> ControlPlaneJob:
    job = storage.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found.")
    return job


@app.get("/api/jobs", response_model=list[ControlPlaneJob])
def list_jobs(limit: int = 20) -> list[ControlPlaneJob]:
    return storage.recent_jobs(min(max(limit, 1), 100))
