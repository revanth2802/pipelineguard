from app.repair import build_repair_plan, execute_repair
from app.scanner import scan_events
from app.seed import generate_batch


def test_repair_plan_separates_safe_and_unsafe_actions() -> None:
    events = generate_batch("bad", 2000)
    plan = build_repair_plan(scan_events(events), events)
    decisions = {decision.field: decision for decision in plan.decisions}

    assert decisions["amount"].disposition == "safe_auto_fix"
    assert decisions["amount"].action == "string_to_integer_cast"
    assert decisions["currency"].disposition == "safe_auto_fix"
    assert decisions["event_id"].action == "idempotent_event_dedupe"
    assert decisions["payment_provider_id"].disposition == "upstream_fix"
    assert decisions["payment_provider_id"].action == "quarantine_record"


def test_repair_executes_safe_actions_and_quarantines_unknowns() -> None:
    events = generate_batch("bad", 2000)
    issues = scan_events(events)

    execution, repaired, quarantined = execute_repair(
        "batch_bad", events, issues
    )

    assert execution.after_status == "PASSED"
    assert execution.after_issues == 0
    assert execution.auto_repaired_records == 1128
    assert execution.quarantined_records == 482
    assert execution.deduplicated_records == 128
    assert execution.cast_values == 680
    assert execution.normalized_values == 320
    assert len(repaired) == 1390
    assert len(quarantined) == 482
    assert execution.downstream_sync_status == "BLOCKED"
    assert scan_events(repaired) == []


def test_conflicting_duplicate_payloads_are_not_auto_deduped() -> None:
    events = generate_batch("good", 100)
    duplicate = events[0].model_copy(deep=True)
    duplicate.amount = 999999
    events.append(duplicate)
    second_duplicate = events[1].model_copy(deep=True)
    second_duplicate.currency = "EUR"
    events.append(second_duplicate)

    plan = build_repair_plan(scan_events(events), events)
    decision = next(item for item in plan.decisions if item.field == "event_id")

    assert decision.disposition == "human_approval"
    assert decision.executable is False
