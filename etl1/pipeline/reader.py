"""Source reader: builds the effective query and yields DataFrame chunks."""

from __future__ import annotations

from typing import Any, Iterator

import pandas as pd

from etl1.config.models import LoadMode, PackageConfig, StepConfig
from etl1.connectors.base import BaseConnector
from etl1.connectors.factory import get_connector
from etl1.connectors.sqlserver import SqlServerConnector
from etl1.watermark.manager import WatermarkManager, build_watermark_query


def read_source(
    step: StepConfig,
    pkg: PackageConfig,
    watermark_manager: WatermarkManager | None,
) -> Iterator[pd.DataFrame]:
    """Yield chunks of source data, handling watermark injection for incremental modes."""
    conn_cfg = pkg.resolved_connections[step.source.connection]
    connector = get_connector(conn_cfg)

    if isinstance(connector, SqlServerConnector):
        query = _build_sql_query(step, watermark_manager)
    else:
        # File sources — query_or_path is ignored by file connectors
        query = step.source.connection

    yield from connector.read_chunks(query, step.chunk_size)


def _build_sql_query(
    step: StepConfig,
    watermark_manager: WatermarkManager | None,
) -> str:
    if step.mode == LoadMode.full:
        # Full reload — read everything
        if step.source.query:
            return step.source.query
        return f"SELECT * FROM {step.source.table}"

    # Incremental modes (append / upsert) — inject watermark
    assert step.watermark, "Incremental mode requires watermark config"
    last_value = watermark_manager.get(step.name) if watermark_manager else None

    if step.source.query:
        # Query already contains :watermark placeholder
        return build_watermark_query(step, last_value)

    # Auto-build incremental query from table name
    table = step.source.table
    col = step.watermark.column
    from etl1.watermark.manager import _format_value, _min_sentinel, WatermarkType
    sentinel = (
        _min_sentinel(step.watermark.type)
        if last_value is None
        else _format_value(last_value, step.watermark.type)
    )
    return f"SELECT * FROM {table} WHERE [{col}] > {sentinel}"
