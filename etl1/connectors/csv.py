"""CSV file connector."""

from __future__ import annotations

from typing import Iterator

import pandas as pd

from etl1.config.models import CsvConnection
from etl1.connectors.base import BaseConnector
from etl1.connectors.type_inference import pandas_dtype_to_sql


class CsvConnector(BaseConnector):
    def __init__(self, cfg: CsvConnection) -> None:
        self._cfg = cfg

    def test_connection(self) -> None:
        import os

        if not os.path.exists(self._cfg.path):
            raise FileNotFoundError(f"CSV file not found: {self._cfg.path}")

    def read_chunks(self, _query_or_path: str, chunk_size: int) -> Iterator[pd.DataFrame]:
        """Yield chunks from the CSV file. The query_or_path argument is ignored;
        the path comes from the connection config."""
        reader = pd.read_csv(
            self._cfg.path,
            sep=self._cfg.delimiter,
            encoding=self._cfg.encoding,
            header=0 if self._cfg.has_header else None,
            chunksize=chunk_size,
            low_memory=False,
        )
        yield from reader

    def get_schema(self, _table_or_path: str) -> dict[str, str]:
        """Infer schema by reading the first infer_rows rows."""
        sample = pd.read_csv(
            self._cfg.path,
            sep=self._cfg.delimiter,
            encoding=self._cfg.encoding,
            header=0 if self._cfg.has_header else None,
            nrows=self._cfg.infer_rows,
            low_memory=False,
        )
        return {col: pandas_dtype_to_sql(dtype) for col, dtype in sample.dtypes.items()}

    def table_exists(self, _table: str) -> bool:
        # File sources are always "read-only" from the tool's perspective.
        return False
