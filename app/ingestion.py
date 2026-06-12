from datetime import datetime, timezone
from typing import Any

from app.models import PipelineEvent


def _timestamp(value: Any) -> str:
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value, timezone.utc).isoformat()
    return str(value or "")


def _generic_event(record: dict[str, Any]) -> PipelineEvent:
    return PipelineEvent(
        event_id=str(record.get("event_id") or record.get("id") or ""),
        event_name=str(
            record.get("event_name")
            or record.get("event_type")
            or record.get("type")
            or ""
        ),
        customer_id=record.get("customer_id") or record.get("customer"),
        payment_provider_id=(
            record.get("payment_provider_id")
            or record.get("payment_intent")
            or record.get("provider_id")
        ),
        amount=record.get("amount"),
        currency=str(record.get("currency") or ""),
        timestamp=_timestamp(
            record.get("timestamp")
            or record.get("created_at")
            or record.get("created")
        ),
        raw_payload=record,
    )


def _stripe_event(record: dict[str, Any]) -> PipelineEvent:
    stripe_object = record.get("data", {}).get("object", {})
    if not isinstance(stripe_object, dict):
        stripe_object = {}
    return PipelineEvent(
        event_id=str(record.get("id") or stripe_object.get("id") or ""),
        event_name=str(record.get("type") or "stripe_event"),
        customer_id=(
            stripe_object.get("customer")
            or stripe_object.get("client_reference_id")
        ),
        payment_provider_id=(
            stripe_object.get("payment_intent")
            or stripe_object.get("charge")
        ),
        amount=(
            stripe_object.get("amount_total")
            if "amount_total" in stripe_object
            else stripe_object.get("amount")
        ),
        currency=str(stripe_object.get("currency") or ""),
        timestamp=_timestamp(record.get("created")),
        raw_payload=record,
    )


def adapt_records(
    records: list[dict[str, Any]], source_format: str = "auto"
) -> tuple[list[PipelineEvent], str]:
    if not records:
        raise ValueError("The batch contains no records")

    detected = source_format
    if detected == "auto":
        first = records[0]
        detected = (
            "stripe"
            if isinstance(first.get("data"), dict)
            and isinstance(first["data"].get("object"), dict)
            and ("type" in first or str(first.get("id", "")).startswith("evt_"))
            else "generic"
        )

    adapter = _stripe_event if detected == "stripe" else _generic_event
    events = [adapter(record) for record in records]
    invalid = [
        index
        for index, event in enumerate(events)
        if not event.event_id or not event.event_name
    ]
    if invalid:
        sample = ", ".join(str(index + 1) for index in invalid[:5])
        raise ValueError(
            f"Records {sample} are missing an event id or event name"
        )
    return events, detected
