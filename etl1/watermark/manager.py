"""Watermark state manager — reads/writes incremental load state to etl_watermarks."""

from __future__ import annotations

import textwrap
from datetime import datetime
from typing import Any

from etl1.config.models import PackageConfig, StepConfig, WatermarkType
from etl1.connectors.sqlserver import SqlServerConnector

_DDL_WATERMARKS = textwrap.dedent("""\
    CREATE TABLE etl_watermarks (
        package_name  VARCHAR(200)  NOT NULL,
        step_name     VARCHAR(200)  NOT NULL,
        watermark_col VARCHAR(200)  NOT NULL,
        last_value    SQL_VARIANT   NULL,
        last_run      DATETIME2     NULL,
        CONSTRAINT PK_etl_watermarks PRIMARY KEY (package_name, step_name)
    )
""")


class WatermarkManager:
    def __init__(self, connector: SqlServerConnector, package_name: str) -> None:
        self._conn = connector
        self._pkg = package_name
        self._ensure_table()

    def _ensure_table(self) -> None:
        if not self._conn.table_exists("etl_watermarks"):
            self._conn.execute_ddl(_DDL_WATERMARKS)

    def get(self, step_name: str) -> Any | None:
        """Return the last watermark value for the step, or None if first run."""
        sql = textwrap.dedent("""\
            SELECT last_value
            FROM etl_watermarks
            WHERE package_name = ? AND step_name = ?
        """)
        return self._conn.query_scalar(sql, self._pkg, step_name)

    def set(self, step_name: str, watermark_col: str, value: Any) -> None:
        """Upsert the watermark value after a successful step run."""
        sql = textwrap.dedent("""\
            MERGE etl_watermarks AS tgt
            USING (SELECT ? AS package_name, ? AS step_name) AS src
                ON tgt.package_name = src.package_name AND tgt.step_name = src.step_name
            WHEN MATCHED THEN
                UPDATE SET last_value = ?, watermark_col = ?, last_run = SYSUTCDATETIME()
            WHEN NOT MATCHED THEN
                INSERT (package_name, step_name, watermark_col, last_value, last_run)
                VALUES (?, ?, ?, ?, SYSUTCDATETIME());
        """)
        self._conn.execute(
            sql,
            self._pkg, step_name,          # USING
            value, watermark_col,           # UPDATE
            self._pkg, step_name, watermark_col, value,  # INSERT
        )

    def reset(self, step_name: str) -> None:
        """Clear the watermark so the next run performs a full reload."""
        sql = textwrap.dedent("""\
            UPDATE etl_watermarks
            SET last_value = NULL, last_run = NULL
            WHERE package_name = ? AND step_name = ?
        """)
        self._conn.execute(sql, self._pkg, step_name)


def build_watermark_query(step: StepConfig, last_value: Any | None) -> str:
    """Inject the watermark value into the source query.

    Replaces the :watermark placeholder with a literal value safe for SQL Server.
    If last_value is None (first run), substitutes a sentinel that returns all rows.
    """
    assert step.watermark, "build_watermark_query called on step without watermark config"

    if last_value is None:
        # First run: return everything
        sentinel = _min_sentinel(step.watermark.type)
    else:
        sentinel = _format_value(last_value, step.watermark.type)

    query = step.source.query or f"SELECT * FROM {step.source.table}"
    return query.replace(":watermark", sentinel)


def _min_sentinel(wm_type: WatermarkType) -> str:
    if wm_type == WatermarkType.integer:
        return "-9223372036854775808"  # BIGINT MIN
    if wm_type == WatermarkType.date:
        return "'1900-01-01'"
    return "'1900-01-01T00:00:00'"  # datetime / datetime2


def _format_value(value: Any, wm_type: WatermarkType) -> str:
    if wm_type == WatermarkType.integer:
        return str(int(value))
    if isinstance(value, datetime):
        return f"'{value.isoformat()}'"
    return f"'{value}'"
