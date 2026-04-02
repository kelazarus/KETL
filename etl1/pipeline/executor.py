"""Step executor: orchestrates schema check → DDL → read → map → write for one step."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

import pandas as pd

from etl1.config.models import (
    PackageConfig,
    SchemaChangeAction,
    StepConfig,
    SqlServerConnection,
)
from etl1.connectors.factory import get_connector
from etl1.connectors.sqlserver import SqlServerConnector
from etl1.pipeline.mapper import align_to_dest, apply_column_map
from etl1.pipeline.reader import read_source
from etl1.pipeline.writer import DestinationWriter
from etl1.schema import comparator, ddl, inspector
from etl1.schema.comparator import ChangeKind, SchemaDiff
from etl1.watermark.manager import WatermarkManager

logger = logging.getLogger(__name__)


@dataclass
class StepResult:
    step_name: str
    rows_read: int
    rows_written: int
    status: str          # "success" | "failed" | "skipped"
    error: str | None = None


def execute_step(
    step: StepConfig,
    pkg: PackageConfig,
    watermark_manager: WatermarkManager | None,
) -> StepResult:
    logger.info("[%s] Starting (mode=%s)", step.name, step.mode)

    dest_conn_cfg = pkg.resolved_connections[step.destination.connection]
    if not isinstance(dest_conn_cfg, SqlServerConnection):
        raise TypeError(f"Step '{step.name}': destination must be a sqlserver connection")

    dest_connector = SqlServerConnector(dest_conn_cfg)

    try:
        # 1. Introspect schemas
        src_schema = inspector.get_source_schema(step, pkg)
        dest_schema = inspector.get_dest_schema(step, pkg)

        # 2. Apply column map to source schema for comparison
        mapped_src_schema = _apply_col_map_to_schema(src_schema, step.column_map)

        # 3. Create destination table if it doesn't exist
        if dest_schema is None:
            logger.info("[%s] Destination table does not exist — creating", step.name)
            create_sql = ddl.create_table(
                step.destination.table,
                mapped_src_schema,
                step.primary_key or None,
            )
            dest_connector.execute_ddl(create_sql)
            dest_schema = dict(mapped_src_schema)

        else:
            # 4. Diff and handle schema changes
            diff = comparator.compare(src_schema, dest_schema, step.column_map)
            _handle_diff(diff, step, dest_connector)
            # Refresh dest schema after any DDL
            dest_schema = inspector.get_dest_schema(step, pkg)

        dest_columns = list(dest_schema.keys())

        # 5. Read source and write
        writer = DestinationWriter(dest_connector, step, dest_columns)
        rows_read = 0

        # Track max watermark seen across chunks
        max_watermark: Any = None
        wm_col = step.watermark.column if step.watermark else None

        for chunk in read_source(step, pkg, watermark_manager):
            rows_read += len(chunk)

            if wm_col and wm_col in chunk.columns:
                chunk_max = chunk[wm_col].max()
                if max_watermark is None or chunk_max > max_watermark:
                    max_watermark = chunk_max

            chunk = apply_column_map(chunk, step.column_map)
            chunk = align_to_dest(chunk, dest_columns, step.name)
            writer.write_chunk(chunk)

        # 6. Update watermark
        if watermark_manager and wm_col and max_watermark is not None:
            watermark_manager.set(step.name, wm_col, max_watermark)

        logger.info(
            "[%s] Completed — %d rows read, %d rows written",
            step.name, rows_read, writer.rows_written,
        )
        return StepResult(
            step_name=step.name,
            rows_read=rows_read,
            rows_written=writer.rows_written,
            status="success",
        )

    except Exception as exc:
        logger.error("[%s] Failed: %s", step.name, exc, exc_info=True)
        return StepResult(
            step_name=step.name,
            rows_read=0,
            rows_written=0,
            status="failed",
            error=str(exc),
        )


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _apply_col_map_to_schema(
    schema: dict[str, str], column_map: dict[str, str]
) -> dict[str, str]:
    """Return a new schema dict with source column names renamed per column_map."""
    result = {}
    for col, col_type in schema.items():
        dest_col = column_map.get(col, col)
        result[dest_col] = col_type
    return result


def _handle_diff(
    diff: SchemaDiff,
    step: StepConfig,
    dest_connector: SqlServerConnector,
) -> None:
    sc = step.schema_config

    for change in diff.new_columns:
        action = sc.on_new_source_column
        if action == SchemaChangeAction.error:
            raise RuntimeError(
                f"[{step.name}] Schema change detected — {change.message}. "
                "Set schema.on_new_source_column to 'add' or 'ignore' to proceed."
            )
        if action == SchemaChangeAction.add:
            logger.info("[%s] Adding column: %s %s", step.name, change.column, change.source_type)
            dest_connector.execute_ddl(
                ddl.add_column(step.destination.table, change.column, change.source_type)
            )
        else:  # ignore / warn
            if action == SchemaChangeAction.warn:
                logger.warning("[%s] %s", step.name, change.message)

    for change in diff.missing_columns:
        action = sc.on_missing_source_column
        if action == SchemaChangeAction.error:
            raise RuntimeError(
                f"[{step.name}] Schema change detected — {change.message}. "
                "Set schema.on_missing_source_column to 'warn' or 'ignore' to proceed."
            )
        if action == SchemaChangeAction.warn:
            logger.warning("[%s] %s", step.name, change.message)
        # ignore/warn both continue; the column will receive NULL values

    for change in diff.type_widenings:
        action = sc.on_type_change
        if action == SchemaChangeAction.error:
            raise RuntimeError(
                f"[{step.name}] Type widening detected — {change.message}. "
                "Set schema.on_type_change to 'warn' or 'ignore' to auto-widen."
            )
        if action in (SchemaChangeAction.add, SchemaChangeAction.ignore):
            logger.info(
                "[%s] Widening column %s: %s → %s",
                step.name, change.column, change.dest_type, change.source_type,
            )
            dest_connector.execute_ddl(
                ddl.widen_column(step.destination.table, change.column, change.source_type)
            )
        elif action == SchemaChangeAction.warn:
            logger.warning("[%s] %s", step.name, change.message)

    for change in diff.type_changes:
        action = sc.on_type_change
        if action != SchemaChangeAction.ignore:
            raise RuntimeError(
                f"[{step.name}] Incompatible type change detected — {change.message}. "
                "This type change is not safe to apply automatically. "
                "Resolve the schema difference manually."
            )
        logger.warning("[%s] Ignoring type mismatch: %s", step.name, change.message)
