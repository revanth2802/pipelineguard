from app.repair import execute_repair
from app.scanner import failed_record_count, scan_events
from app.seed import generate_showcase_batch


def test_showcase_incident_has_grounded_failures_and_clean_release() -> None:
    events = generate_showcase_batch()
    issues = scan_events(events)
    counts = {issue.field: issue.failure_count for issue in issues}

    assert len(events) == 5000
    assert counts == {
        "payment_provider_id": 420,
        "customer_id": 180,
        "amount": 900,
        "currency": 550,
        "event_id": 250,
    }
    assert failed_record_count(events) == 2030

    execution, released, quarantined = execute_repair(
        "showcase", events, issues
    )

    assert execution.auto_repaired_records == 1450
    assert execution.released_records == 4170
    assert execution.quarantined_records == 580
    assert execution.deduplicated_records == 250
    assert execution.cast_values == 900
    assert execution.normalized_values == 500
    assert execution.after_status == "PASSED"
    assert scan_events(released) == []
    assert len(quarantined) == 580
