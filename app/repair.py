from datetime import datetime, timezone
from textwrap import dedent
from uuid import uuid4

from app.models import (
    DetectedIssue,
    PipelineEvent,
    RepairDecision,
    RepairExecution,
    RepairPlan,
)
from app.scanner import scan_events


GENERATED_PATCH = dedent(
    '''
    def repair_payment_event(record: dict) -> tuple[dict | None, str | None]:
        # Unsafe to infer: isolate the record for upstream correction.
        if not record.get("payment_provider_id"):
            return None, "missing payment_provider_id"
        if not record.get("customer_id"):
            return None, "missing customer_id"

        # Safe only when the complete value is an integer literal.
        amount = record.get("amount")
        if isinstance(amount, str) and amount.isdigit():
            record["amount"] = int(amount)

        # Safe only for three-letter alphabetic currency codes.
        currency = record.get("currency")
        if (
            isinstance(currency, str)
            and len(currency) == 3
            and currency.isalpha()
        ):
            record["currency"] = currency.upper()

        return record, None


    def repair_payment_batch(records: list[dict]) -> tuple[list[dict], list[dict]]:
        released = []
        quarantined = []
        seen_event_ids = set()

        for record in records:
            repaired, reason = repair_payment_event(record.copy())
            if reason:
                quarantined.append({"record": record, "reason": reason})
                continue

            # Safe only after duplicate payload equality was proven for the batch.
            if repaired["event_id"] in seen_event_ids:
                continue
            seen_event_ids.add(repaired["event_id"])
            released.append(repaired)

        return released, quarantined
    '''
).strip()


def _decision(issue: DetectedIssue, events: list[PipelineEvent]) -> RepairDecision:
    if issue.issue == "type_drift" and issue.field == "amount":
        failing = [
            event.amount
            for event in events
            if isinstance(event.amount, str)
        ]
        safe = bool(failing) and all(value.isdigit() for value in failing)
        return RepairDecision(
            field=issue.field,
            issue=issue.issue,
            disposition="safe_auto_fix" if safe else "quarantine",
            action="string_to_integer_cast" if safe else "quarantine_record",
            reason=(
                "Every failing amount is a base-10 integer string."
                if safe
                else "At least one amount cannot be losslessly cast to an integer."
            ),
            affected_records=issue.failure_count,
            safety_check="all(isinstance(value, str) and value.isdigit())",
            executable=safe,
        )

    if issue.issue == "format_drift" and issue.field == "currency":
        failing = [
            event.currency
            for event in events
            if not (len(event.currency) == 3 and event.currency.isupper())
        ]
        safe = bool(failing) and all(
            len(value) == 3 and value.isalpha() for value in failing
        )
        return RepairDecision(
            field=issue.field,
            issue=issue.issue,
            disposition="safe_auto_fix" if safe else "quarantine",
            action="uppercase_normalization" if safe else "quarantine_record",
            reason=(
                "Every failing value is a three-letter alphabetic currency code."
                if safe
                else "At least one value is not a recognizable three-letter code."
            ),
            affected_records=issue.failure_count,
            safety_check="all(len(value) == 3 and value.isalpha())",
            executable=safe,
        )

    if issue.issue == "duplicate_spike" and issue.field == "event_id":
        safe = _duplicates_are_identical(events)
        return RepairDecision(
            field=issue.field,
            issue=issue.issue,
            disposition="safe_auto_fix" if safe else "human_approval",
            action="idempotent_event_dedupe" if safe else "no_automatic_action",
            reason=(
                "Repeated event ids contain identical records, so retaining the "
                "first occurrence is lossless."
                if safe
                else "Repeated event ids contain conflicting payloads."
            ),
            affected_records=issue.failure_count,
            safety_check="all(records_with_same_event_id_are_identical)",
            executable=safe,
        )

    if issue.issue == "missing_required_field":
        return RepairDecision(
            field=issue.field,
            issue=issue.issue,
            disposition="upstream_fix",
            action="quarantine_record",
            reason=(
                f"Missing {issue.field} cannot be inferred without inventing "
                "payment ownership or provider identity."
            ),
            affected_records=issue.failure_count,
            safety_check="required_identifier_is_present",
            executable=True,
        )

    return RepairDecision(
        field=issue.field,
        issue=issue.issue,
        disposition="human_approval",
        action="no_automatic_action",
        reason="No approved deterministic repair policy matches this failure.",
        affected_records=issue.failure_count,
        safety_check="manual_review_required",
        executable=False,
    )


def _duplicates_are_identical(events: list[PipelineEvent]) -> bool:
    seen: dict[str, PipelineEvent] = {}
    for event in events:
        previous = seen.get(event.event_id)
        if previous and previous != event:
            return False
        seen[event.event_id] = event
    return True


def build_repair_plan(
    issues: list[DetectedIssue], events: list[PipelineEvent]
) -> RepairPlan:
    decisions = [_decision(issue, events) for issue in issues]
    safe = sum(decision.disposition == "safe_auto_fix" for decision in decisions)
    quarantine = sum(
        decision.action == "quarantine_record" for decision in decisions
    )
    upstream = sum(decision.disposition == "upstream_fix" for decision in decisions)
    return RepairPlan(
        summary=(
            f"{safe} safe repairs can run automatically; {quarantine} rules "
            f"require quarantine and {upstream} upstream producer fixes."
        ),
        decisions=decisions,
        safe_repairs=safe,
        quarantine_rules=quarantine,
        upstream_fixes=upstream,
        generated_patch=GENERATED_PATCH,
        generated_by="policy",
    )


def execute_repair(
    source_batch_id: str,
    events: list[PipelineEvent],
    issues: list[DetectedIssue],
) -> tuple[RepairExecution, list[PipelineEvent], list[PipelineEvent]]:
    plan = build_repair_plan(issues, events)
    executable = {
        decision.action
        for decision in plan.decisions
        if decision.executable
    }
    repaired: list[PipelineEvent] = []
    quarantined: list[PipelineEvent] = []
    seen_ids: set[str] = set()
    cast_values = 0
    normalized_values = 0
    deduplicated_records = 0
    auto_repaired_records = 0

    for original in events:
        event = original.model_copy(deep=True)
        record_repaired = False

        if "quarantine_record" in executable and (
            not event.payment_provider_id or not event.customer_id
        ):
            quarantined.append(event)
            continue

        if "idempotent_event_dedupe" in executable:
            if event.event_id in seen_ids:
                deduplicated_records += 1
                auto_repaired_records += 1
                continue
            seen_ids.add(event.event_id)

        if (
            "string_to_integer_cast" in executable
            and isinstance(event.amount, str)
            and event.amount.isdigit()
        ):
            event.amount = int(event.amount)
            cast_values += 1
            record_repaired = True

        if (
            "uppercase_normalization" in executable
            and len(event.currency) == 3
            and event.currency.isalpha()
            and not event.currency.isupper()
        ):
            event.currency = event.currency.upper()
            normalized_values += 1
            record_repaired = True

        if record_repaired:
            auto_repaired_records += 1
        repaired.append(event)

    remaining = scan_events(repaired)
    execution = RepairExecution(
        id=str(uuid4()),
        created_at=datetime.now(timezone.utc),
        source_batch_id=source_batch_id,
        repaired_batch_id=f"{source_batch_id}_repaired",
        quarantine_batch_id=f"{source_batch_id}_quarantine",
        input_records=len(events),
        auto_repaired_records=auto_repaired_records,
        released_records=len(repaired),
        quarantined_records=len(quarantined),
        deduplicated_records=deduplicated_records,
        normalized_values=normalized_values,
        cast_values=cast_values,
        before_issues=len(issues),
        after_issues=len(remaining),
        after_status="PASSED" if not remaining else "FAILED",
        downstream_sync_status="BLOCKED",
        remaining_issues=remaining,
        applied_actions=sorted(executable),
        generated_patch=plan.generated_patch,
    )
    return execution, repaired, quarantined
