import csv
import json
from pathlib import Path

from app.repair import execute_repair
from app.scanner import failed_record_count, scan_events
from app.seed import generate_showcase_batch


OUTPUT_DIR = Path("data/demo")


def export_record(event) -> dict:
    record = event.model_dump(exclude={"raw_payload"})
    record.update(event.raw_payload)
    return record


def main() -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    events = generate_showcase_batch()
    issues = scan_events(events)
    execution, released, quarantined = execute_repair(
        "checkout_release_regression_20260612",
        events,
        issues,
    )
    records = [export_record(event) for event in events]

    jsonl_path = OUTPUT_DIR / "checkout_release_regression.jsonl"
    with jsonl_path.open("w", encoding="utf-8") as handle:
        for record in records:
            handle.write(json.dumps(record, separators=(",", ":")) + "\n")

    csv_path = OUTPUT_DIR / "checkout_release_regression.csv"
    with csv_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(records[0]))
        writer.writeheader()
        writer.writerows(records)

    manifest = {
        "dataset": "Checkout Release Regression",
        "story": (
            "checkout-api@3.19.0 introduced serializer, locale, and identity "
            "mapping regressions while a retry-policy change replayed messages."
        ),
        "source": "synthetic Stripe-style checkout events",
        "safe_for_demo": True,
        "contains_real_customer_data": False,
        "records": len(events),
        "failed_records": failed_record_count(events),
        "violations": {
            issue.field: {
                "issue": issue.issue,
                "records": issue.failure_count,
                "rate_percent": issue.failure_rate,
                "severity": issue.severity,
            }
            for issue in issues
        },
        "expected_agent_outcome": {
            "auto_repaired_records": execution.auto_repaired_records,
            "released_records": execution.released_records,
            "quarantined_records": execution.quarantined_records,
            "deduplicated_records": execution.deduplicated_records,
            "cast_values": execution.cast_values,
            "normalized_values": execution.normalized_values,
            "released_contract_status": execution.after_status,
            "remaining_issues": execution.after_issues,
        },
        "files": {
            "jsonl": jsonl_path.name,
            "csv": csv_path.name,
        },
    }
    (OUTPUT_DIR / "checkout_release_regression_manifest.json").write_text(
        json.dumps(manifest, indent=2) + "\n",
        encoding="utf-8",
    )
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
