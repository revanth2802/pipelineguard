from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field


Severity = Literal["Low", "Medium", "High", "Critical"]
RepairDisposition = Literal[
    "safe_auto_fix", "quarantine", "upstream_fix", "human_approval"
]
JobStatus = Literal["queued", "running", "completed", "failed"]
JobType = Literal["scan", "repair", "create_issue", "resolve"]


class PipelineEvent(BaseModel):
    event_id: str
    event_name: str
    customer_id: str | None
    payment_provider_id: str | None
    amount: Any
    currency: str
    timestamp: str
    raw_payload: dict[str, Any] = Field(default_factory=dict)


class DetectedIssue(BaseModel):
    check: str
    field: str
    issue: str
    expected: str
    actual: str
    failure_count: int
    failure_rate: float
    severity: Severity
    samples: list[dict[str, Any]] = Field(default_factory=list)


class ImpactAnalysis(BaseModel):
    summary: str
    downstream_impact: str
    evidence: list[str]
    suggested_fix: str
    github_issue_title: str
    github_issue_body: str
    generated_by: Literal["ai", "deterministic"]


class RepairDecision(BaseModel):
    field: str
    issue: str
    disposition: RepairDisposition
    action: str
    reason: str
    affected_records: int
    safety_check: str
    executable: bool


class RepairPlan(BaseModel):
    summary: str
    decisions: list[RepairDecision]
    safe_repairs: int
    quarantine_rules: int
    upstream_fixes: int
    generated_patch: str
    generated_by: Literal["ai", "policy"]


class ScanReport(BaseModel):
    id: str
    created_at: datetime
    batch_id: str
    source_name: str
    status: Literal["PASSED", "FAILED"]
    severity: Severity
    records_scanned: int
    failed_records: int
    failure_rate: float
    issues: list[DetectedIssue]
    analysis: ImpactAnalysis
    repair_plan: RepairPlan | None = None
    github_issue_url: str = ""
    langfuse_trace_url: str = ""
    integrations: dict[str, str] = Field(default_factory=dict)


class BatchSummary(BaseModel):
    batch_id: str
    source_name: str
    records: int
    scenario: Literal[
        "good", "bad", "showcase", "airbyte", "upload", "webhook"
    ]


class IngestBatchRequest(BaseModel):
    source_name: str = "payments-events"
    source_format: Literal["auto", "generic", "stripe"] = "auto"
    records: list[dict[str, Any]]


class IssueResult(BaseModel):
    status: Literal["created", "simulated"]
    url: str
    provider: str
    message: str


class RepairExecution(BaseModel):
    id: str
    created_at: datetime
    source_batch_id: str
    repaired_batch_id: str
    quarantine_batch_id: str
    input_records: int
    auto_repaired_records: int
    released_records: int
    quarantined_records: int
    deduplicated_records: int
    normalized_values: int
    cast_values: int
    before_issues: int
    after_issues: int
    after_status: Literal["PASSED", "FAILED"]
    downstream_sync_status: Literal["BLOCKED"]
    remaining_issues: list[DetectedIssue]
    applied_actions: list[str]
    generated_patch: str


class ControlPlaneJob(BaseModel):
    id: str
    created_at: datetime
    updated_at: datetime
    job_type: JobType
    status: JobStatus
    batch_id: str = ""
    payload: dict[str, Any] = Field(default_factory=dict)
    result: dict[str, Any] = Field(default_factory=dict)
    error: str = ""
