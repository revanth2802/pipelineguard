from collections import defaultdict
from datetime import datetime
import re
from typing import Any

from app.models import DetectedIssue, PipelineEvent


CURRENCY_PATTERN = re.compile(r"^[A-Z]{3}$")


def _sample(event: PipelineEvent) -> dict[str, Any]:
    return event.model_dump(exclude={"raw_payload"})


def _issue(
    *,
    check: str,
    field: str,
    issue: str,
    expected: str,
    actual: str,
    failures: list[PipelineEvent],
    total: int,
    severity: str,
) -> DetectedIssue:
    return DetectedIssue(
        check=check,
        field=field,
        issue=issue,
        expected=expected,
        actual=actual,
        failure_count=len(failures),
        failure_rate=round((len(failures) / total) * 100, 1) if total else 0,
        severity=severity,
        samples=[_sample(event) for event in failures[:2]],
    )


def scan_events(events: list[PipelineEvent]) -> list[DetectedIssue]:
    if not events:
        return []

    total = len(events)
    issues: list[DetectedIssue] = []

    required_provider = [
        event for event in events if not event.payment_provider_id
    ]
    if required_provider:
        issues.append(
            _issue(
                check="required_field",
                field="payment_provider_id",
                issue="missing_required_field",
                expected="non-null string",
                actual=f"null in {len(required_provider)} records",
                failures=required_provider,
                total=total,
                severity="High",
            )
        )

    required_customer = [event for event in events if not event.customer_id]
    if required_customer:
        issues.append(
            _issue(
                check="required_field",
                field="customer_id",
                issue="missing_required_field",
                expected="non-null string",
                actual=f"null in {len(required_customer)} records",
                failures=required_customer,
                total=total,
                severity="High",
            )
        )

    non_numeric = [
        event
        for event in events
        if isinstance(event.amount, bool)
        or not isinstance(event.amount, (int, float))
    ]
    if non_numeric:
        issues.append(
            _issue(
                check="type",
                field="amount",
                issue="type_drift",
                expected="number",
                actual=type(non_numeric[0].amount).__name__,
                failures=non_numeric,
                total=total,
                severity="High",
            )
        )

    invalid_currency = [
        event for event in events if not CURRENCY_PATTERN.fullmatch(event.currency)
    ]
    if invalid_currency:
        examples = sorted({event.currency for event in invalid_currency})[:3]
        issues.append(
            _issue(
                check="format",
                field="currency",
                issue="format_drift",
                expected="uppercase ISO-4217 code",
                actual=", ".join(examples),
                failures=invalid_currency,
                total=total,
                severity="Medium",
            )
        )

    invalid_timestamps = []
    for event in events:
        try:
            datetime.fromisoformat(event.timestamp.replace("Z", "+00:00"))
        except (TypeError, ValueError):
            invalid_timestamps.append(event)
    if invalid_timestamps:
        issues.append(
            _issue(
                check="format",
                field="timestamp",
                issue="invalid_timestamp",
                expected="ISO-8601 timestamp",
                actual="unparseable timestamp",
                failures=invalid_timestamps,
                total=total,
                severity="Medium",
            )
        )

    duplicate_groups: dict[str, list[PipelineEvent]] = defaultdict(list)
    for event in events:
        duplicate_groups[event.event_id].append(event)
    duplicate_records = [
        event
        for group in duplicate_groups.values()
        if len(group) > 1
        for event in group[1:]
    ]
    duplicate_rate = len(duplicate_records) / total
    if duplicate_rate > 0.01:
        issues.append(
            _issue(
                check="uniqueness",
                field="event_id",
                issue="duplicate_spike",
                expected="duplicate rate <= 1%",
                actual=f"{duplicate_rate * 100:.1f}% duplicate rate",
                failures=duplicate_records,
                total=total,
                severity="Medium",
            )
        )

    return issues


def failed_record_count(events: list[PipelineEvent]) -> int:
    failed_indexes: set[int] = set()
    first_seen: dict[str, int] = {}

    for index, event in enumerate(events):
        if (
            not event.payment_provider_id
            or not event.customer_id
            or isinstance(event.amount, bool)
            or not isinstance(event.amount, (int, float))
            or not CURRENCY_PATTERN.fullmatch(event.currency)
        ):
            failed_indexes.add(index)

        try:
            datetime.fromisoformat(event.timestamp.replace("Z", "+00:00"))
        except (TypeError, ValueError):
            failed_indexes.add(index)

        if event.event_id in first_seen:
            failed_indexes.add(index)
        else:
            first_seen[event.event_id] = index

    return len(failed_indexes)


def highest_severity(issues: list[DetectedIssue]) -> str:
    rank = {"Low": 0, "Medium": 1, "High": 2, "Critical": 3}
    return max((issue.severity for issue in issues), key=rank.get, default="Low")
