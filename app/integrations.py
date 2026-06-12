from contextlib import contextmanager
import json
import os
from typing import Any, Iterator

import anyio
import httpx

from app.config import Settings
from app.models import (
    DetectedIssue,
    ImpactAnalysis,
    IssueResult,
    RepairPlan,
    ScanReport,
)


SYSTEM_PROMPT = """You are PipelineGuard, an AI data pipeline reliability agent.
Analyze deterministic data quality scan results and produce an actionable report.
Never invent facts. Use only the supplied metrics and samples.
Return exactly one valid JSON object with these required fields:
{
  "summary": "string",
  "downstream_impact": "string",
  "evidence": ["string"],
  "suggested_fix": "string",
  "github_issue_title": "string",
  "github_issue_body": "string"
}
Do not add, rename, or omit fields. Every field except evidence must be a string.
Mention exact rates and affected fields. If a root cause is uncertain, say suspected."""


def _parse_json_response(content: str) -> dict[str, Any]:
    content = content.strip()
    if content.startswith("```"):
        lines = content.splitlines()
        content = "\n".join(lines[1:-1]).strip()
    return json.loads(content)


async def request_ai_json(
    settings: Settings,
    system_prompt: str,
    payload: dict[str, Any],
) -> dict[str, Any]:
    timeout = httpx.Timeout(40.0, connect=10.0)
    async with httpx.AsyncClient(timeout=timeout) as client:
        if settings.anthropic_api_key:
            response = await client.post(
                f"{settings.anthropic_base_url.rstrip('/')}/messages",
                headers={
                    "x-api-key": settings.anthropic_api_key,
                    "anthropic-version": "2023-06-01",
                    "Content-Type": "application/json",
                },
                json={
                    "model": settings.anthropic_model,
                    "max_tokens": 4096,
                    "temperature": 0.1,
                    "system": (
                        f"{system_prompt}\nReturn only the JSON object without "
                        "markdown fences or commentary."
                    ),
                    "messages": [
                        {"role": "user", "content": json.dumps(payload)}
                    ],
                },
            )
            response.raise_for_status()
            blocks = response.json()["content"]
            content = "".join(
                block.get("text", "")
                for block in blocks
                if block.get("type") == "text"
            )
            return _parse_json_response(content)

        response = await client.post(
            f"{settings.openai_base_url.rstrip('/')}/chat/completions",
            headers={
                "Authorization": f"Bearer {settings.openai_api_key}",
                "Content-Type": "application/json",
            },
            json={
                "model": settings.openai_model,
                "temperature": 0.1,
                "response_format": {"type": "json_object"},
                "messages": [
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": json.dumps(payload)},
                ],
            },
        )
        response.raise_for_status()
        content = response.json()["choices"][0]["message"]["content"]
        return _parse_json_response(content)


def deterministic_analysis(
    source_name: str,
    batch_id: str,
    total: int,
    failed: int,
    issues: list[DetectedIssue],
) -> ImpactAnalysis:
    if not issues:
        title = f"Data contract passed for {source_name}"
        return ImpactAnalysis(
            summary=f"All {total:,} records passed the configured data contract.",
            downstream_impact=(
                "No schema or quality regression was detected in this batch."
            ),
            evidence=["All six deterministic contract checks passed."],
            suggested_fix="No action required. Continue monitoring the next batch.",
            github_issue_title=title,
            github_issue_body=f"# {title}\n\nBatch `{batch_id}` passed validation.",
            generated_by="deterministic",
        )

    evidence = [
        (
            f"`{issue.field}`: {issue.issue.replace('_', ' ')} affected "
            f"{issue.failure_count:,} records ({issue.failure_rate:.1f}%)."
        )
        for issue in issues
    ]
    fields = ", ".join(f"`{issue.field}`" for issue in issues)
    sample = issues[0].samples[0] if issues[0].samples else {}
    issue_lines = "\n".join(f"- {item}" for item in evidence)
    sample_json = json.dumps(sample, indent=2)
    body = f"""# Data contract failure in {source_name}

## Status
PipelineGuard marked batch `{batch_id}` as **FAILED**.

## Summary
{failed:,} of {total:,} records violated at least one contract check. Drift was detected in {fields}.

## Impact
Billing reconciliation and revenue analytics may be inaccurate. Downstream AI systems may also retrieve malformed or duplicated payment events.

## PipelineGuard Action
- Numeric string amounts are eligible for a guarded integer cast.
- Three-letter lowercase currencies are eligible for uppercase normalization.
- Identical repeated event ids are eligible for idempotent dedupe.
- Records missing required identifiers are quarantined, never guessed.

## Evidence
{issue_lines}

## Failed Sample
```json
{sample_json}
```

## Suggested Fix
Fix the upstream checkout producer so `payment_provider_id` is always emitted as
a required non-null string. PipelineGuard can repair the reversible format drift,
but quarantined records require the missing provider identity from the source.

## Recommended Owner
Payments / Data Platform
"""
    return ImpactAnalysis(
        summary=(
            f"{failed:,} of {total:,} records failed deterministic validation "
            f"across {len(issues)} contract checks."
        ),
        downstream_impact=(
            "Billing reconciliation and revenue analytics may be inaccurate; "
            "downstream AI reporting can inherit malformed or duplicated events."
        ),
        evidence=evidence,
        suggested_fix=(
            "Auto-repair reversible format drift, quarantine records with missing "
            "identifiers, and fix the checkout producer to emit required provider data."
        ),
        github_issue_title=f"[PipelineGuard] Data contract failure: {source_name}",
        github_issue_body=body,
        generated_by="deterministic",
    )


async def analyze_with_ai(
    settings: Settings,
    source_name: str,
    batch_id: str,
    total: int,
    failed: int,
    issues: list[DetectedIssue],
) -> ImpactAnalysis:
    fallback = deterministic_analysis(source_name, batch_id, total, failed, issues)
    if not settings.ai_enabled or not issues:
        return fallback

    payload = {
        "source_name": source_name,
        "batch_id": batch_id,
        "records_scanned": total,
        "failed_records": failed,
        "detected_issues": [issue.model_dump() for issue in issues],
    }
    try:
        parsed = await request_ai_json(settings, SYSTEM_PROMPT, payload)
        return ImpactAnalysis(
            **parsed,
            generated_by="ai",
        )
    except Exception:
        return fallback


async def classify_repair_plan_with_ai(
    settings: Settings,
    source_name: str,
    issues: list[DetectedIssue],
    plan: RepairPlan,
) -> RepairPlan:
    if not settings.ai_enabled or not issues:
        return plan

    payload = {
        "source_name": source_name,
        "detected_issues": [issue.model_dump() for issue in issues],
        "policy_gated_decisions": [
            decision.model_dump() for decision in plan.decisions
        ],
    }
    prompt = """You are the repair planner for a payment data pipeline.
The deterministic policy decisions in the input are immutable safety limits.
Explain why each decision is appropriate using payment-domain impact.
Do not change dispositions, actions, executable flags, counts, or safety checks.
    Return JSON with:
{"summary": "...", "reasons": {"field_name": "domain-specific reason", ...}}"""
    try:
        parsed = await request_ai_json(settings, prompt, payload)
        reasons = parsed.get("reasons", {})
        enriched = plan.model_copy(deep=True)
        enriched.summary = parsed.get("summary", plan.summary)
        for decision in enriched.decisions:
            if isinstance(reasons.get(decision.field), str):
                decision.reason = reasons[decision.field]
        enriched.generated_by = "ai"
        return enriched
    except Exception:
        return plan


class TraceContext:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.client: Any = None
        self.span: Any = None
        self.trace_url = ""

    def __enter__(self) -> "TraceContext":
        if not self.settings.langfuse_enabled:
            return self
        try:
            from langfuse import Langfuse

            self.client = Langfuse(
                public_key=self.settings.langfuse_public_key,
                secret_key=self.settings.langfuse_secret_key,
                base_url=self.settings.langfuse_base_url,
            )
            self.span = self.client.start_observation(
                name="pipelineguard-scan",
                as_type="agent",
                input={"workflow": "data-contract-drift-investigation"},
            )
            trace_id = getattr(self.span, "trace_id", "")
            if trace_id:
                self.trace_url = self.client.get_trace_url(trace_id=trace_id) or ""
        except Exception:
            self.span = None
        return self

    def update(self, output: dict[str, Any]) -> None:
        if self.span:
            try:
                self.span.update(output=output)
            except Exception:
                pass

    def __exit__(self, *_: object) -> None:
        if self.span:
            try:
                self.span.end()
                if self.client:
                    self.client.flush()
            except Exception:
                pass


@contextmanager
def trace_scan(settings: Settings) -> Iterator[TraceContext]:
    with TraceContext(settings) as trace:
        yield trace


async def create_github_issue(
    settings: Settings, report: ScanReport
) -> IssueResult:
    if not settings.composio_enabled:
        return IssueResult(
            status="simulated",
            url="",
            provider="Composio preview",
            message=(
                "Issue body generated. Connect Composio and GitHub in .env to "
                "create the live issue."
            ),
        )

    try:
        os.environ.setdefault("COMPOSIO_CACHE_DIR", "/tmp/composio-cache")
        from composio import Composio

        composio = Composio(api_key=settings.composio_api_key)
        with anyio.fail_after(30):
            result = await anyio.to_thread.run_sync(
                lambda: composio.tools.execute(
                    slug="GITHUB_CREATE_AN_ISSUE",
                    user_id=settings.composio_user_id,
                    arguments={
                        "owner": settings.github_owner,
                        "repo": settings.github_repo,
                        "title": report.analysis.github_issue_title,
                        "body": report.analysis.github_issue_body,
                    },
                ),
                abandon_on_cancel=True,
            )
        if not result.successful:
            raise RuntimeError(result.error or "Composio tool execution failed")
        data = result.data
        url = (
            data.get("html_url")
            or data.get("url")
            or data.get("issue", {}).get("html_url", "")
        )
        return IssueResult(
            status="created",
            url=url,
            provider="Composio + GitHub",
            message="Engineering issue created from the scan evidence.",
        )
    except Exception as exc:
        return IssueResult(
            status="simulated",
            url="",
            provider="Composio preview",
            message=f"Live action unavailable; issue content is ready ({type(exc).__name__}).",
        )


async def trigger_airbyte_sync(settings: Settings) -> dict[str, Any]:
    if not settings.airbyte_enabled:
        return {
            "status": "simulated",
            "message": "Demo batch ingested locally; add Airbyte credentials for live sync.",
        }
    try:
        async with httpx.AsyncClient(timeout=30) as client:
            response = await client.post(
                f"{settings.airbyte_api_url.rstrip('/')}/jobs",
                headers={
                    "Authorization": f"Bearer {settings.airbyte_api_token}",
                    "Content-Type": "application/json",
                },
                json={
                    "jobType": "sync",
                    "connectionId": settings.airbyte_connection_id,
                },
            )
            response.raise_for_status()
            return {"status": "triggered", "job": response.json()}
    except Exception as exc:
        return {
            "status": "fallback",
            "message": f"Airbyte unavailable; local ingestion continued ({type(exc).__name__}).",
        }
