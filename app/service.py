import asyncio
from datetime import datetime, timezone
from uuid import uuid4

from app.config import Settings
from app.integrations import (
    analyze_with_ai,
    classify_repair_plan_with_ai,
    trace_scan,
)
from app.models import RepairExecution, ScanReport
from app.repair import build_repair_plan, execute_repair
from app.scanner import failed_record_count, highest_severity, scan_events
from app.storage import Storage


async def run_scan(
    settings: Settings,
    storage: Storage,
    storage_name: str,
    batch_id: str,
    source_name: str = "payments-events",
) -> ScanReport:
    events = storage.load_batch(batch_id)
    if not events:
        raise ValueError(f"Batch {batch_id} was not found")

    with trace_scan(settings) as trace:
        issues = scan_events(events)
        failed = failed_record_count(events)
        policy_plan = build_repair_plan(issues, events)
        repair_plan, analysis = await asyncio.gather(
            classify_repair_plan_with_ai(
                settings, source_name, issues, policy_plan
            ),
            analyze_with_ai(
                settings,
                source_name,
                batch_id,
                len(events),
                failed,
                issues,
            ),
        )
        report = ScanReport(
            id=str(uuid4()),
            created_at=datetime.now(timezone.utc),
            batch_id=batch_id,
            source_name=source_name,
            status="FAILED" if issues else "PASSED",
            severity=highest_severity(issues),
            records_scanned=len(events),
            failed_records=failed,
            failure_rate=round((failed / len(events)) * 100, 1),
            issues=issues,
            analysis=analysis,
            repair_plan=repair_plan,
            langfuse_trace_url=trace.trace_url,
            integrations={
                "ingestion": (
                    "Airbyte connected" if settings.airbyte_enabled else "Airbyte demo"
                ),
                "warehouse": storage_name,
                "analysis": (
                    f"{settings.ai_provider}: {settings.ai_model}"
                    if analysis.generated_by == "ai"
                    else "Deterministic fallback"
                ),
                "observability": (
                    "Langfuse active"
                    if settings.langfuse_enabled
                    else "Langfuse ready"
                ),
                "action": (
                    "Composio active"
                    if settings.composio_enabled
                    else "Composio ready"
                ),
            },
        )
        trace.update(
            {
                "status": report.status,
                "severity": report.severity,
                "issues": len(report.issues),
                "failed_records": report.failed_records,
            }
        )
        storage.save_report(report)
        return report


def run_repair(storage: Storage, report: ScanReport) -> RepairExecution:
    events = storage.load_batch(report.batch_id)
    if not events:
        raise ValueError(f"Batch {report.batch_id} was not found")
    if not report.issues:
        raise ValueError("The latest batch has no contract failures to repair")

    execution, repaired, quarantined = execute_repair(
        report.batch_id, events, report.issues
    )
    storage.save_batch(
        execution.repaired_batch_id,
        report.source_name,
        repaired,
    )
    storage.save_batch(
        execution.quarantine_batch_id,
        f"{report.source_name}-quarantine",
        quarantined,
    )
    return execution
