"""Build the correct connector from a resolved connection config."""

from __future__ import annotations

from etl1.config.models import (
    ConnectorType,
    CsvConnection,
    JsonConnection,
    SqlServerConnection,
)
from etl1.connectors.base import BaseConnector
from etl1.connectors.csv import CsvConnector
from etl1.connectors.json_connector import JsonConnector
from etl1.connectors.sqlserver import SqlServerConnector


def get_connector(cfg) -> BaseConnector:
    if isinstance(cfg, SqlServerConnection):
        return SqlServerConnector(cfg)
    if isinstance(cfg, CsvConnection):
        return CsvConnector(cfg)
    if isinstance(cfg, JsonConnection):
        return JsonConnector(cfg)
    raise TypeError(f"No connector available for config type: {type(cfg).__name__}")
