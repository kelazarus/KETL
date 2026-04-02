"""Destination writer: bulk insert, full reload, and upsert via MERGE."""

from __future__ import annotations

import logging
from typing import Any

import pandas as pd

from etl1.config.models import LoadMode, StepConfig
from etl1.connectors.sqlserver import SqlServerConnector

logger = logging.getLogger(__name__)

_TEMP_TABLE = "##etl1_staging"


class DestinationWriter:
    """Manages writes for a single step run."""

    def __init__(
        self,
        connector: SqlServerConnector,
        step: StepConfig,
        dest_columns: list[str],
    ) -> None:
        self._conn = connector
        self._step = step
        self._dest_columns = dest_columns
        self._rows_written = 0
        self._first_chunk = True

    def write_chunk(self, df: pd.DataFrame) -> None:
        if df.empty:
            return

        if self._step.mode == LoadMode.full:
            if self._first_chunk:
                self._conn.truncate(self._step.destination.table)
                self._first_chunk = False
            n = self._conn.bulk_insert(self._step.destination.table, df)
            self._rows_written += n

        elif self._step.mode == LoadMode.append:
            n = self._conn.bulk_insert(self._step.destination.table, df)
            self._rows_written += n

        elif self._step.mode == LoadMode.upsert:
            self._upsert_chunk(df)

    def _upsert_chunk(self, df: pd.DataFrame) -> None:
        temp = _TEMP_TABLE
        try:
            self._conn.drop_temp_table(temp)
            self._conn.create_temp_table_like(temp, self._step.destination.table)
            self._conn.bulk_insert(temp, df)
            updated, inserted = self._conn.merge_from_temp(
                target_table=self._step.destination.table,
                temp_table=temp,
                primary_key=self._step.primary_key,
                all_columns=self._dest_columns,
            )
            self._rows_written += updated + inserted
            logger.debug(
                "[%s] Upsert chunk: %d updated, %d inserted",
                self._step.name, updated, inserted,
            )
        finally:
            self._conn.drop_temp_table(temp)

    @property
    def rows_written(self) -> int:
        return self._rows_written
