from datetime import datetime, timezone

from app.integrations import deterministic_analysis
from app.models import ScanReport
from app.seed import generate_batch
from app.storage import SQLiteStorage


def test_sqlite_round_trip(tmp_path) -> None:
    storage = SQLiteStorage(str(tmp_path / "test.db"))
    events = generate_batch("good", 10)
    storage.save_batch("batch_test", "payments-events", events)

    loaded = storage.load_batch("batch_test")
    assert len(loaded) == 10
    assert loaded[0] == events[0]

    analysis = deterministic_analysis(
        "payments-events", "batch_test", 10, 0, []
    )
    report = ScanReport(
        id="report_test",
        created_at=datetime.now(timezone.utc),
        batch_id="batch_test",
        source_name="payments-events",
        status="PASSED",
        severity="Low",
        records_scanned=10,
        failed_records=0,
        failure_rate=0,
        issues=[],
        analysis=analysis,
    )
    storage.save_report(report)

    loaded_report = storage.latest_report()
    assert loaded_report is not None
    assert loaded_report.id == "report_test"

