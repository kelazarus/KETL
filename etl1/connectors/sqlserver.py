"""SQL Server connector using pyodbc."""

from __future__ import annotations

import textwrap
from typing import Any, Iterator

import pandas as pd
import pyodbc

from etl1.config.models import AuthType, SqlServerConnection
from etl1.connectors.base import BaseConnector


def _build_connection_string(cfg: SqlServerConnection) -> str:
    if cfg.auth == AuthType.windows:
        return (
            f"DRIVER={{{cfg.driver}}};"
            f"SERVER={cfg.server},{cfg.port};"
            f"DATABASE={cfg.database};"
            "Trusted_Connection=yes;"
        )
    return (
        f"DRIVER={{{cfg.driver}}};"
        f"SERVER={cfg.server},{cfg.port};"
        f"DATABASE={cfg.database};"
        f"UID={cfg.username};"
        f"PWD={cfg.password};"
    )


class SqlServerConnector(BaseConnector):
    def __init__(self, cfg: SqlServerConnection) -> None:
        self._cfg = cfg
        self._conn_str = _build_connection_string(cfg)

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _connect(self) -> pyodbc.Connection:
        conn = pyodbc.connect(self._conn_str, autocommit=False)
        conn.setdecimalplaces(10)
        return conn

    # ------------------------------------------------------------------
    # BaseConnector interface
    # ------------------------------------------------------------------

    def test_connection(self) -> None:
        with self._connect() as conn:
            conn.execute("SELECT 1")

    def read_chunks(self, query: str, chunk_size: int) -> Iterator[pd.DataFrame]:
        """Stream query results in chunks without loading everything into RAM."""
        with self._connect() as conn:
            cursor = conn.cursor()
            cursor.fast_executemany = True
            cursor.execute(query)
            columns = [col[0] for col in cursor.description]
            while True:
                rows = cursor.fetchmany(chunk_size)
                if not rows:
                    break
                yield pd.DataFrame.from_records(rows, columns=columns)

    def get_schema(self, table: str) -> dict[str, str]:
        """Return column → SQL type for a table in the configured database.

        Handles schema-qualified names like 'dbo.customers'.
        """
        parts = table.split(".")
        if len(parts) == 2:
            schema_name, table_name = parts
        else:
            schema_name, table_name = "dbo", parts[0]

        query = textwrap.dedent("""\
            SELECT COLUMN_NAME, DATA_TYPE,
                   CHARACTER_MAXIMUM_LENGTH,
                   NUMERIC_PRECISION, NUMERIC_SCALE
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
            ORDER BY ORDINAL_POSITION
        """)
        with self._connect() as conn:
            cursor = conn.cursor()
            cursor.execute(query, schema_name, table_name)
            rows = cursor.fetchall()

        result: dict[str, str] = {}
        for col_name, data_type, char_max, num_prec, num_scale in rows:
            result[col_name] = _format_type(data_type, char_max, num_prec, num_scale)
        return result

    def table_exists(self, table: str) -> bool:
        parts = table.split(".")
        if len(parts) == 2:
            schema_name, table_name = parts
        else:
            schema_name, table_name = "dbo", parts[0]

        query = textwrap.dedent("""\
            SELECT COUNT(1) FROM INFORMATION_SCHEMA.TABLES
            WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
        """)
        with self._connect() as conn:
            cursor = conn.cursor()
            cursor.execute(query, schema_name, table_name)
            return cursor.fetchone()[0] > 0

    # ------------------------------------------------------------------
    # Write operations (used by writer.py)
    # ------------------------------------------------------------------

    def execute_ddl(self, sql: str) -> None:
        """Execute a DDL statement (CREATE TABLE, ALTER TABLE, etc.)."""
        with self._connect() as conn:
            conn.autocommit = True
            conn.execute(sql)

    def bulk_insert(self, table: str, df: pd.DataFrame) -> int:
        """Fast-executemany INSERT. Returns row count."""
        if df.empty:
            return 0
        cols = ", ".join(f"[{c}]" for c in df.columns)
        placeholders = ", ".join("?" * len(df.columns))
        sql = f"INSERT INTO {table} ({cols}) VALUES ({placeholders})"
        rows = [tuple(r) for r in df.itertuples(index=False, name=None)]
        with self._connect() as conn:
            cursor = conn.cursor()
            cursor.fast_executemany = True
            cursor.executemany(sql, rows)
            conn.commit()
        return len(rows)

    def truncate(self, table: str) -> None:
        with self._connect() as conn:
            conn.autocommit = True
            conn.execute(f"TRUNCATE TABLE {table}")

    def merge_from_temp(
        self,
        target_table: str,
        temp_table: str,
        primary_key: list[str],
        all_columns: list[str],
    ) -> tuple[int, int]:
        """MERGE temp_table → target_table on primary_key.

        Returns (rows_updated, rows_inserted).
        """
        pk_join = " AND ".join(
            f"tgt.[{k}] = src.[{k}]" for k in primary_key
        )
        non_pk_cols = [c for c in all_columns if c not in primary_key]
        update_set = ", ".join(f"tgt.[{c}] = src.[{c}]" for c in non_pk_cols)
        insert_cols = ", ".join(f"[{c}]" for c in all_columns)
        insert_vals = ", ".join(f"src.[{c}]" for c in all_columns)

        merge_sql = textwrap.dedent(f"""\
            MERGE {target_table} AS tgt
            USING {temp_table} AS src ON {pk_join}
            WHEN MATCHED THEN
                UPDATE SET {update_set}
            WHEN NOT MATCHED BY TARGET THEN
                INSERT ({insert_cols}) VALUES ({insert_vals})
            OUTPUT $action;
        """)

        with self._connect() as conn:
            cursor = conn.cursor()
            cursor.execute(merge_sql)
            actions = [row[0] for row in cursor.fetchall()]
            conn.commit()

        updated = actions.count("UPDATE")
        inserted = actions.count("INSERT")
        return updated, inserted

    def create_temp_table_like(self, temp_table: str, source_table: str) -> None:
        """Create a temp table with the same structure as source_table."""
        sql = f"SELECT TOP 0 * INTO {temp_table} FROM {source_table}"
        with self._connect() as conn:
            conn.autocommit = True
            conn.execute(sql)

    def drop_temp_table(self, temp_table: str) -> None:
        sql = f"IF OBJECT_ID('tempdb..{temp_table}') IS NOT NULL DROP TABLE {temp_table}"
        with self._connect() as conn:
            conn.autocommit = True
            conn.execute(sql)

    def query_scalar(self, sql: str, *params: Any) -> Any:
        """Execute a query and return the first column of the first row."""
        with self._connect() as conn:
            cursor = conn.cursor()
            cursor.execute(sql, *params)
            row = cursor.fetchone()
            return row[0] if row else None

    def execute(self, sql: str, *params: Any) -> None:
        """Execute a DML statement."""
        with self._connect() as conn:
            cursor = conn.cursor()
            cursor.execute(sql, *params)
            conn.commit()


# ---------------------------------------------------------------------------
# Type formatting helpers
# ---------------------------------------------------------------------------


def _format_type(
    data_type: str,
    char_max: int | None,
    num_prec: int | None,
    num_scale: int | None,
) -> str:
    dt = data_type.upper()
    if dt in ("VARCHAR", "NVARCHAR", "CHAR", "NCHAR"):
        length = char_max if char_max and char_max != -1 else "MAX"
        return f"{dt}({length})"
    if dt in ("DECIMAL", "NUMERIC") and num_prec is not None:
        scale = num_scale or 0
        return f"{dt}({num_prec},{scale})"
    return dt
