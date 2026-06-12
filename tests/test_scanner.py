from app.scanner import failed_record_count, highest_severity, scan_events
from app.seed import generate_batch


def test_good_batch_passes_contract() -> None:
    issues = scan_events(generate_batch("good", 200))

    assert issues == []
    assert failed_record_count(generate_batch("good", 200)) == 0
    assert highest_severity(issues) == "Low"


def test_bad_batch_detects_expected_drift() -> None:
    issues = scan_events(generate_batch("bad", 2000))
    issue_names = {issue.issue for issue in issues}

    assert issue_names == {
        "missing_required_field",
        "type_drift",
        "format_drift",
        "duplicate_spike",
    }
    assert highest_severity(issues) == "High"

    provider_issue = next(
        issue for issue in issues if issue.field == "payment_provider_id"
    )
    assert provider_issue.failure_count == 482
    assert provider_issue.failure_rate == 24.1

    amount_issue = next(issue for issue in issues if issue.field == "amount")
    assert amount_issue.failure_count == 680
    assert amount_issue.failure_rate == 34.0

    currency_issue = next(issue for issue in issues if issue.field == "currency")
    assert currency_issue.failure_count == 320
    assert currency_issue.failure_rate == 16.0
    assert failed_record_count(generate_batch("bad", 2000)) == 1610


def test_duplicate_threshold_uses_duplicate_records_only() -> None:
    events = generate_batch("good", 100)
    events[-1].event_id = events[0].event_id

    issues = scan_events(events)

    assert all(issue.issue != "duplicate_spike" for issue in issues)

    events[-2].event_id = events[1].event_id
    issues = scan_events(events)

    duplicate_issue = next(issue for issue in issues if issue.issue == "duplicate_spike")
    assert duplicate_issue.failure_count == 2
    assert duplicate_issue.failure_rate == 2.0
