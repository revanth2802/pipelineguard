from app.ingestion import adapt_records
from app.repair import execute_repair
from app.scanner import scan_events


def test_stripe_checkout_event_is_adapted_with_raw_payload() -> None:
    payload = {
        "id": "evt_1",
        "type": "checkout.session.completed",
        "created": 1710000000,
        "data": {
            "object": {
                "id": "cs_1",
                "customer": "cus_1",
                "payment_intent": "pi_1",
                "amount_total": 1299,
                "currency": "usd",
            }
        },
    }

    events, detected = adapt_records([payload], "auto")

    assert detected == "stripe"
    assert events[0].event_id == "evt_1"
    assert events[0].payment_provider_id == "pi_1"
    assert events[0].amount == 1299
    assert events[0].currency == "usd"
    assert events[0].raw_payload == payload


def test_generic_export_maps_common_payment_fields() -> None:
    payload = {
        "id": "payment_1",
        "event_type": "payment.completed",
        "customer": "customer_1",
        "payment_intent": "provider_1",
        "amount": "4200",
        "currency": "usd",
        "created_at": "2026-06-12T12:00:00Z",
    }

    events, detected = adapt_records([payload], "auto")

    assert detected == "generic"
    assert events[0].event_name == "payment.completed"
    assert events[0].customer_id == "customer_1"
    assert events[0].amount == "4200"


def test_real_record_with_two_repairs_counts_once() -> None:
    payload = {
        "event_id": "payment_1",
        "event_name": "payment.completed",
        "customer_id": "customer_1",
        "payment_provider_id": "provider_1",
        "amount": "4200",
        "currency": "usd",
        "timestamp": "2026-06-12T12:00:00Z",
    }
    events, _ = adapt_records([payload], "generic")
    issues = scan_events(events)

    execution, repaired, quarantined = execute_repair(
        "real_batch", events, issues
    )

    assert execution.auto_repaired_records == 1
    assert execution.cast_values == 1
    assert execution.normalized_values == 1
    assert execution.after_status == "PASSED"
    assert repaired[0].amount == 4200
    assert repaired[0].currency == "USD"
    assert quarantined == []


def test_ingestion_rejects_records_without_identity() -> None:
    try:
        adapt_records([{"amount": 1000}], "generic")
    except ValueError as exc:
        assert "event id or event name" in str(exc)
    else:
        raise AssertionError("Expected invalid source record to be rejected")
