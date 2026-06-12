from abc import ABC, abstractmethod
from datetime import datetime, timezone
import json
import sqlite3
from threading import Lock, RLock

from app.config import Settings
from app.models import ControlPlaneJob, PipelineEvent, ScanReport


class Storage(ABC):
    @abstractmethod
    def save_batch(
        self, batch_id: str, source_name: str, events: list[PipelineEvent]
    ) -> None:
        raise NotImplementedError

    @abstractmethod
    def load_batch(self, batch_id: str) -> list[PipelineEvent]:
        raise NotImplementedError

    @abstractmethod
    def latest_batch_id(self) -> str | None:
        raise NotImplementedError

    @abstractmethod
    def save_report(self, report: ScanReport) -> None:
        raise NotImplementedError

    @abstractmethod
    def latest_report(self) -> ScanReport | None:
        raise NotImplementedError

    @abstractmethod
    def update_issue_url(self, report_id: str, url: str) -> None:
        raise NotImplementedError

    @abstractmethod
    def save_job(self, job: ControlPlaneJob) -> None:
        raise NotImplementedError

    @abstractmethod
    def get_job(self, job_id: str) -> ControlPlaneJob | None:
        raise NotImplementedError

    @abstractmethod
    def next_queued_job(self) -> ControlPlaneJob | None:
        raise NotImplementedError

    @abstractmethod
    def recent_jobs(self, limit: int = 20) -> list[ControlPlaneJob]:
        raise NotImplementedError


class SQLiteStorage(Storage):
    def __init__(self, path: str):
        self.path = path
        self.lock = Lock()
        self._initialize()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.path)
        connection.row_factory = sqlite3.Row
        return connection

    def _initialize(self) -> None:
        with self._connect() as connection:
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS batches (
                    batch_id TEXT PRIMARY KEY,
                    source_name TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    events_json TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS reports (
                    id TEXT PRIMARY KEY,
                    created_at TEXT NOT NULL,
                    report_json TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS jobs (
                    id TEXT PRIMARY KEY,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    status TEXT NOT NULL,
                    job_json TEXT NOT NULL
                );
                """
            )

    def save_batch(
        self, batch_id: str, source_name: str, events: list[PipelineEvent]
    ) -> None:
        payload = json.dumps([event.model_dump() for event in events])
        with self.lock, self._connect() as connection:
            connection.execute(
                """
                INSERT OR REPLACE INTO batches
                (batch_id, source_name, created_at, events_json)
                VALUES (?, ?, ?, ?)
                """,
                (
                    batch_id,
                    source_name,
                    datetime.now(timezone.utc).isoformat(),
                    payload,
                ),
            )

    def load_batch(self, batch_id: str) -> list[PipelineEvent]:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT events_json FROM batches WHERE batch_id = ?", (batch_id,)
            ).fetchone()
        if not row:
            return []
        return [PipelineEvent.model_validate(event) for event in json.loads(row[0])]

    def latest_batch_id(self) -> str | None:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT batch_id FROM batches ORDER BY created_at DESC LIMIT 1"
            ).fetchone()
        return row[0] if row else None

    def save_report(self, report: ScanReport) -> None:
        with self.lock, self._connect() as connection:
            connection.execute(
                """
                INSERT OR REPLACE INTO reports (id, created_at, report_json)
                VALUES (?, ?, ?)
                """,
                (report.id, report.created_at.isoformat(), report.model_dump_json()),
            )

    def latest_report(self) -> ScanReport | None:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT report_json FROM reports ORDER BY created_at DESC LIMIT 1"
            ).fetchone()
        return ScanReport.model_validate_json(row[0]) if row else None

    def update_issue_url(self, report_id: str, url: str) -> None:
        with self.lock, self._connect() as connection:
            row = connection.execute(
                "SELECT report_json FROM reports WHERE id = ?", (report_id,)
            ).fetchone()
            if not row:
                return
            report = ScanReport.model_validate_json(row[0])
            report.github_issue_url = url
            connection.execute(
                "UPDATE reports SET report_json = ? WHERE id = ?",
                (report.model_dump_json(), report_id),
            )

    def save_job(self, job: ControlPlaneJob) -> None:
        with self.lock, self._connect() as connection:
            connection.execute(
                """
                INSERT OR REPLACE INTO jobs
                (id, created_at, updated_at, status, job_json)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    job.id,
                    job.created_at.isoformat(),
                    job.updated_at.isoformat(),
                    job.status,
                    job.model_dump_json(),
                ),
            )

    def get_job(self, job_id: str) -> ControlPlaneJob | None:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT job_json FROM jobs WHERE id = ?", (job_id,)
            ).fetchone()
        return ControlPlaneJob.model_validate_json(row[0]) if row else None

    def next_queued_job(self) -> ControlPlaneJob | None:
        with self._connect() as connection:
            row = connection.execute(
                """
                SELECT job_json FROM jobs
                WHERE status = 'queued'
                ORDER BY created_at ASC LIMIT 1
                """
            ).fetchone()
        return ControlPlaneJob.model_validate_json(row[0]) if row else None

    def recent_jobs(self, limit: int = 20) -> list[ControlPlaneJob]:
        with self._connect() as connection:
            rows = connection.execute(
                """
                SELECT job_json FROM jobs
                ORDER BY created_at DESC LIMIT ?
                """,
                (limit,),
            ).fetchall()
        return [ControlPlaneJob.model_validate_json(row[0]) for row in rows]


class ClickHouseStorage(Storage):
    def __init__(self, settings: Settings):
        import clickhouse_connect

        self.lock = RLock()
        self.client = clickhouse_connect.get_client(
            host=settings.clickhouse_host,
            port=settings.clickhouse_port,
            username=settings.clickhouse_user,
            password=settings.clickhouse_password,
            database=settings.clickhouse_database,
            secure=settings.clickhouse_secure,
        )
        self._initialize()

    def _initialize(self) -> None:
        with self.lock:
            self.client.command(
                """
                CREATE TABLE IF NOT EXISTS pipelineguard_batches (
                    batch_id String,
                    source_name String,
                    created_at DateTime64(3),
                    events_json String
                ) ENGINE = ReplacingMergeTree(created_at)
                ORDER BY batch_id
                """
            )
            self.client.command(
                """
                CREATE TABLE IF NOT EXISTS pipelineguard_jobs (
                    id String,
                    created_at DateTime64(3),
                    updated_at DateTime64(3),
                    status LowCardinality(String),
                    job_json String
                ) ENGINE = ReplacingMergeTree(updated_at)
                ORDER BY id
                """
            )
            self.client.command(
                """
                CREATE TABLE IF NOT EXISTS pipelineguard_reports (
                    id String,
                    created_at DateTime64(3),
                    report_json String
                ) ENGINE = ReplacingMergeTree(created_at)
                ORDER BY id
                """
            )

    def save_batch(
        self, batch_id: str, source_name: str, events: list[PipelineEvent]
    ) -> None:
        payload = json.dumps([event.model_dump() for event in events])
        with self.lock:
            self.client.insert(
                "pipelineguard_batches",
                [[batch_id, source_name, datetime.now(timezone.utc), payload]],
                column_names=["batch_id", "source_name", "created_at", "events_json"],
            )

    def load_batch(self, batch_id: str) -> list[PipelineEvent]:
        with self.lock:
            result = self.client.query(
                """
                SELECT events_json FROM pipelineguard_batches FINAL
                WHERE batch_id = %(batch_id)s ORDER BY created_at DESC LIMIT 1
                """,
                parameters={"batch_id": batch_id},
            )
        if not result.result_rows:
            return []
        return [
            PipelineEvent.model_validate(event)
            for event in json.loads(result.result_rows[0][0])
        ]

    def latest_batch_id(self) -> str | None:
        with self.lock:
            result = self.client.query(
                """
                SELECT batch_id FROM pipelineguard_batches FINAL
                ORDER BY created_at DESC LIMIT 1
                """
            )
        return result.result_rows[0][0] if result.result_rows else None

    def save_report(self, report: ScanReport) -> None:
        with self.lock:
            self.client.insert(
                "pipelineguard_reports",
                [[report.id, report.created_at, report.model_dump_json()]],
                column_names=["id", "created_at", "report_json"],
            )

    def latest_report(self) -> ScanReport | None:
        with self.lock:
            result = self.client.query(
                """
                SELECT report_json FROM pipelineguard_reports FINAL
                ORDER BY created_at DESC LIMIT 1
                """
            )
        return (
            ScanReport.model_validate_json(result.result_rows[0][0])
            if result.result_rows
            else None
        )

    def update_issue_url(self, report_id: str, url: str) -> None:
        with self.lock:
            result = self.client.query(
                """
                SELECT report_json FROM pipelineguard_reports FINAL
                WHERE id = %(id)s ORDER BY created_at DESC LIMIT 1
                """,
                parameters={"id": report_id},
            )
            if not result.result_rows:
                return
            report = ScanReport.model_validate_json(result.result_rows[0][0])
            report.github_issue_url = url
            self.save_report(report)

    def save_job(self, job: ControlPlaneJob) -> None:
        with self.lock:
            self.client.insert(
                "pipelineguard_jobs",
                [[
                    job.id,
                    job.created_at,
                    job.updated_at,
                    job.status,
                    job.model_dump_json(),
                ]],
                column_names=[
                    "id",
                    "created_at",
                    "updated_at",
                    "status",
                    "job_json",
                ],
            )

    def get_job(self, job_id: str) -> ControlPlaneJob | None:
        with self.lock:
            result = self.client.query(
                """
                SELECT job_json FROM pipelineguard_jobs FINAL
                WHERE id = %(id)s ORDER BY updated_at DESC LIMIT 1
                """,
                parameters={"id": job_id},
            )
        return (
            ControlPlaneJob.model_validate_json(result.result_rows[0][0])
            if result.result_rows
            else None
        )

    def next_queued_job(self) -> ControlPlaneJob | None:
        with self.lock:
            result = self.client.query(
                """
                SELECT job_json FROM pipelineguard_jobs FINAL
                WHERE status = 'queued'
                ORDER BY created_at ASC LIMIT 1
                """
            )
        return (
            ControlPlaneJob.model_validate_json(result.result_rows[0][0])
            if result.result_rows
            else None
        )

    def recent_jobs(self, limit: int = 20) -> list[ControlPlaneJob]:
        with self.lock:
            result = self.client.query(
                """
                SELECT job_json FROM pipelineguard_jobs FINAL
                ORDER BY created_at DESC LIMIT %(limit)s
                """,
                parameters={"limit": limit},
            )
        return [
            ControlPlaneJob.model_validate_json(row[0])
            for row in result.result_rows
        ]


def create_storage(settings: Settings) -> tuple[Storage, str]:
    if settings.clickhouse_enabled:
        try:
            return ClickHouseStorage(settings), "ClickHouse"
        except Exception:
            pass
    return SQLiteStorage(settings.database_path), "SQLite fallback"
