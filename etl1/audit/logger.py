"""Audit logger — writes run metadata to etl_audit in the destination DB."""

from __future__ import annotations

import textwrap
import uuid
from datetime import datetime, timezone

from etl1.config.models import PackageConfig
from etl1.connectors.sqlserver import SqlServerConnector
from etl1.pipeline.executor import StepResult

_DDL_AUDIT = textwrap.dedent("""\
    CREATE TABLE etl_audit (
        run_id        UNIQUEIDENTIFIER NOT NULL DEFAULT NEWID(),
        package_name  VARCHAR(200)     NOT NULL,
        step_name     VARCHAR(200)     NOT NULL,
        started_at    DATETIME2        NOT NULL,
        finished_at   DATETIME2        NULL,
        rows_read     BIGINT           NULL,
        rows_written  BIGINT           NULL,
        status        VARCHAR(20)      NOT NULL,
        error_msg     NVARCHAR(MAX)    NULL,
        CONSTRAINT PK_etl_audit PRIMARY KEY (run_id)
    )
""")


class AuditLogger:
    def __init__(self, connector: SqlServerConnector, package_name: str) -> None:
        self._conn = connector
        self._pkg = package_name
        self._run_id = str(uuid.uuid4())
        self._ensure_table()

    def _ensure_table(self) -> None:
        if not self._conn.table_exists("etl_audit"):
            self._conn.execute_ddl(_DDL_AUDIT)

    def log_step_start(self, step_name: str) -> datetime:
        """Insert a pending audit row and return the start timestamp."""
        started_at = datetime.now(timezone.utc)
        sql = textwrap.dedent("""\
            INSERT INTO etl_audit
                (run_id, package_name, step_name, started_at, status)
            VALUES (?, ?, ?, ?, 'running')
        """)
        self._conn.execute(sql, self._run_id, self._pkg, step_name, started_at)
        return started_at

    def log_step_end(
        self,
        step_name: str,
        started_at: datetime,
        result: StepResult,
    ) -> None:
        finished_at = datetime.now(timezone.utc)
        sql = textwrap.dedent("""\
            UPDATE etl_audit
            SET finished_at  = ?,
                rows_read    = ?,
                rows_written = ?,
                status       = ?,
                error_msg    = ?
            WHERE run_id = ? AND step_name = ?
        """)
        self._conn.execute(
            sql,
            finished_at,
            result.rows_read,
            result.rows_written,
            result.status,
            result.error,
            self._run_id,
            step_name,
        )

    @property
    def run_id(self) -> str:
        return self._run_id
