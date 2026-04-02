"""JSON file connector."""

from __future__ import annotations

import json
import os
from typing import Iterator

import pandas as pd

from etl1.config.models import JsonConnection
from etl1.connectors.base import BaseConnector
from etl1.connectors.type_inference import pandas_dtype_to_sql


class JsonConnector(BaseConnector):
    def __init__(self, cfg: JsonConnection) -> None:
        self._cfg = cfg

    def test_connection(self) -> None:
        if not os.path.exists(self._cfg.path):
            raise FileNotFoundError(f"JSON file not found: {self._cfg.path}")

    def _load_full(self) -> pd.DataFrame:
        if self._cfg.format == "lines":
            return pd.read_json(
                self._cfg.path,
                lines=True,
                encoding=self._cfg.encoding,
            )
        with open(self._cfg.path, encoding=self._cfg.encoding) as fh:
            data = json.load(fh)
        if isinstance(data, list):
            return pd.DataFrame(data)
        raise ValueError(
            f"JSON file '{self._cfg.path}' must contain a top-level array. "
            "For object-per-line format set format: lines in the connection config."
        )

    def read_chunks(self, _query_or_path: str, chunk_size: int) -> Iterator[pd.DataFrame]:
        df = self._load_full()
        for start in range(0, len(df), chunk_size):
            yield df.iloc[start : start + chunk_size].copy()

    def get_schema(self, _table_or_path: str) -> dict[str, str]:
        df = self._load_full()
        sample = df.head(self._cfg.infer_rows)
        return {col: pandas_dtype_to_sql(dtype) for col, dtype in sample.dtypes.items()}

    def table_exists(self, _table: str) -> bool:
        return False
