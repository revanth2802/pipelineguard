from datetime import datetime, timedelta, timezone
import random

from app.models import PipelineEvent


SHOWCASE_TIMESTAMP = datetime(2026, 6, 12, 18, 30, tzinfo=timezone.utc)


def generate_showcase_batch(count: int = 5000) -> list[PipelineEvent]:
    if count != 5000:
        raise ValueError("The showcase incident is calibrated for 5,000 records")

    rng = random.Random(20260612)
    merchants = [
        ("merchant_northstar", "US", "USD"),
        ("merchant_atlas", "US", "USD"),
        ("merchant_lumen", "GB", "GBP"),
        ("merchant_ember", "DE", "EUR"),
        ("merchant_harbor", "FR", "EUR"),
        ("merchant_summit", "CA", "CAD"),
    ]
    payment_methods = ["card", "card", "card", "wallet", "bank_transfer"]
    events: list[PipelineEvent] = []

    for index in range(count):
        merchant_id, country, currency = merchants[index % len(merchants)]
        event_name = (
            "checkout.session.completed"
            if index % 8
            else "payment_intent.succeeded"
        )
        amount: int | str = rng.randint(900, 85000)
        customer_id: str | None = f"cus_pg_{rng.randint(100000, 999999)}"
        provider_id: str | None = f"pi_pg_{rng.randint(1000000, 9999999)}"
        producer_version = "checkout-api@3.18.2"
        incident_signature = "healthy"

        # A serializer rollout emitted integer minor units as strings.
        if 600 <= index < 1500:
            amount = str(amount)
            producer_version = "checkout-api@3.19.0"
            incident_signature = "amount_serializer_regression"

        # A shared locale helper lowercased ISO currency codes.
        if 1300 <= index < 1850:
            currency = currency.lower()
            producer_version = "checkout-api@3.19.0"
            incident_signature = "currency_locale_regression"

        # One provider adapter dropped payment intent identifiers.
        if 1800 <= index < 2220:
            provider_id = None
            producer_version = "checkout-api@3.19.0"
            incident_signature = "provider_mapping_loss"

        # A guest-checkout mapping also lost customer ownership.
        if 2200 <= index < 2380:
            customer_id = None
            producer_version = "checkout-api@3.19.0"
            incident_signature = "customer_mapping_loss"

        occurred_at = SHOWCASE_TIMESTAMP - timedelta(
            milliseconds=index * 620
        )
        events.append(
            PipelineEvent(
                event_id=f"evt_pg_{index:07d}",
                event_name=event_name,
                customer_id=customer_id,
                payment_provider_id=provider_id,
                amount=amount,
                currency=currency,
                timestamp=occurred_at.isoformat(),
                raw_payload={
                    "source": "checkout-service",
                    "producer_version": producer_version,
                    "schema_version": "payments-v1",
                    "deployment_id": (
                        "deploy_checkout_3190"
                        if producer_version.endswith("3.19.0")
                        else "deploy_checkout_3182"
                    ),
                    "incident_signature": incident_signature,
                    "merchant_id": merchant_id,
                    "country": country,
                    "payment_method": payment_methods[index % len(payment_methods)],
                    "region": "eu-west-1" if country in {"GB", "DE", "FR"} else "us-east-1",
                    "trace_id": f"trace_pg_{rng.randint(10000000, 99999999)}",
                    "source_partition": index % 12,
                    "source_offset": 880000 + index,
                },
            )
        )

    # A retry-policy regression replayed 250 complete messages. Payload equality
    # makes deduplication provably lossless.
    for index in range(4000, 4250):
        events[index] = events[index - 1000].model_copy(deep=True)

    return events


def generate_batch(scenario: str, count: int = 2000) -> list[PipelineEvent]:
    if scenario == "showcase":
        return generate_showcase_batch(5000)

    rng = random.Random(42 if scenario == "good" else 86)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    events: list[PipelineEvent] = []

    for index in range(count):
        event_id = f"evt_{index:05d}"
        amount: int | str = rng.randint(500, 25000)
        currency = "USD"
        provider: str | None = f"pi_{rng.randint(10000, 99999)}"

        if scenario == "bad":
            if index < 482:
                provider = None
            if 482 <= index < 1162:
                amount = str(amount)
            if 1162 <= index < 1482:
                currency = "usd"

        events.append(
            PipelineEvent(
                event_id=event_id,
                event_name="checkout_completed",
                customer_id=f"cus_{rng.randint(100, 999)}",
                payment_provider_id=provider,
                amount=amount,
                currency=currency,
                timestamp=(now - timedelta(seconds=index)).isoformat(),
                raw_payload={
                    "source": "pipelineguard-demo-generator",
                    "scenario": scenario,
                    "record_index": index,
                },
            )
        )

    if scenario == "bad":
        # Repeat complete events so idempotent dedupe is provably safe.
        for index in range(1482, 1610):
            original = events[index + 128]
            events[index] = original.model_copy(deep=True)

    return events
