"""Pydantic v2 models for ETL1 package configuration."""

from __future__ import annotations

from enum import Enum
from typing import Any

from pydantic import BaseModel, Field, model_validator


# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------


class ConnectorType(str, Enum):
    sqlserver = "sqlserver"
    csv = "csv"
    json = "json"


class AuthType(str, Enum):
    windows = "windows"
    sql = "sql"


class LoadMode(str, Enum):
    full = "full"
    append = "append"
    upsert = "upsert"


class WatermarkType(str, Enum):
    datetime = "datetime"
    date = "date"
    integer = "integer"


class SchemaChangeAction(str, Enum):
    add = "add"
    error = "error"
    ignore = "ignore"
    warn = "warn"


# ---------------------------------------------------------------------------
# Connection config
# ---------------------------------------------------------------------------


class SqlServerConnection(BaseModel):
    type: ConnectorType = ConnectorType.sqlserver
    server: str
    database: str
    auth: AuthType = AuthType.windows
    username: str | None = None
    password: str | None = None
    port: int = 1433
    driver: str = "ODBC Driver 17 for SQL Server"

    @model_validator(mode="after")
    def check_sql_auth_fields(self) -> SqlServerConnection:
        if self.auth == AuthType.sql and (not self.username or not self.password):
            raise ValueError("username and password are required when auth=sql")
        return self


class CsvConnection(BaseModel):
    type: ConnectorType = ConnectorType.csv
    path: str
    delimiter: str = ","
    encoding: str = "utf-8"
    has_header: bool = True
    # Number of rows to sample for type inference
    infer_rows: int = 1000


class JsonConnection(BaseModel):
    type: ConnectorType = ConnectorType.json
    path: str
    encoding: str = "utf-8"
    # "array" for [{...}, ...], "lines" for newline-delimited JSON
    format: str = "array"
    infer_rows: int = 1000


ConnectionConfig = SqlServerConnection | CsvConnection | JsonConnection


# ---------------------------------------------------------------------------
# Step sub-configs
# ---------------------------------------------------------------------------


class SourceConfig(BaseModel):
    connection: str  # key into package connections dict
    # Either table OR query must be provided for SQL sources;
    # file sources use only the connection path.
    table: str | None = None
    query: str | None = None

    @model_validator(mode="after")
    def check_sql_source(self) -> SourceConfig:
        # Validation that sql sources have table or query is deferred to
        # runtime when we know the connector type.
        return self


class DestinationConfig(BaseModel):
    connection: str
    table: str


class WatermarkConfig(BaseModel):
    column: str
    type: WatermarkType = WatermarkType.datetime


class SchemaConfig(BaseModel):
    on_new_source_column: SchemaChangeAction = SchemaChangeAction.error
    on_missing_source_column: SchemaChangeAction = SchemaChangeAction.warn
    on_type_change: SchemaChangeAction = SchemaChangeAction.error


class StepConfig(BaseModel):
    name: str
    source: SourceConfig
    destination: DestinationConfig
    mode: LoadMode = LoadMode.full
    primary_key: list[str] = Field(default_factory=list)
    watermark: WatermarkConfig | None = None
    schema_config: SchemaConfig = Field(default_factory=SchemaConfig, alias="schema")
    column_map: dict[str, str] = Field(default_factory=dict)
    depends_on: list[str] = Field(default_factory=list)
    chunk_size: int = 10_000

    model_config = {"populate_by_name": True}

    @model_validator(mode="after")
    def validate_mode_requirements(self) -> StepConfig:
        if self.mode == LoadMode.upsert:
            if not self.primary_key:
                raise ValueError(f"Step '{self.name}': primary_key is required for mode=upsert")
            if self.watermark is None:
                raise ValueError(f"Step '{self.name}': watermark is required for mode=upsert")
        if self.mode == LoadMode.append and self.watermark is None:
            raise ValueError(f"Step '{self.name}': watermark is required for mode=append")
        return self


# ---------------------------------------------------------------------------
# Package (top-level)
# ---------------------------------------------------------------------------


class PackageMeta(BaseModel):
    name: str
    audit_connection: str | None = None


class PackageConfig(BaseModel):
    package: PackageMeta
    connections: dict[str, Any]  # raw; resolved to typed models by loader
    steps: list[StepConfig]

    # Resolved after loading
    resolved_connections: dict[str, ConnectionConfig] = Field(
        default_factory=dict, exclude=True
    )

    model_config = {"arbitrary_types_allowed": True}
