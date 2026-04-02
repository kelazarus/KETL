"""Abstract base class for all ETL1 connectors."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Iterator

import pandas as pd


class BaseConnector(ABC):
    """Common interface for source and destination connectors."""

    @abstractmethod
    def test_connection(self) -> None:
        """Raise an exception if the connection cannot be established."""

    @abstractmethod
    def read_chunks(self, query_or_path: str, chunk_size: int) -> Iterator[pd.DataFrame]:
        """Yield DataFrames of at most chunk_size rows."""

    @abstractmethod
    def get_schema(self, table_or_path: str) -> dict[str, str]:
        """Return {column_name: sql_type_string} for a table or file."""

    @abstractmethod
    def table_exists(self, table: str) -> bool:
        """Return True if the destination table exists."""
