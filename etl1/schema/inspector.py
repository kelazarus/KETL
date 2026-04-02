"""Schema introspection: get column→type mappings from sources and destinations."""

from __future__ import annotations

from etl1.config.models import PackageConfig, StepConfig
from etl1.connectors.base import BaseConnector
from etl1.connectors.factory import get_connector


def get_source_schema(step: StepConfig, pkg: PackageConfig) -> dict[str, str]:
    """Return {column: sql_type} for the step's source."""
    conn_cfg = pkg.resolved_connections[step.source.connection]
    connector = get_connector(conn_cfg)

    # For SQL sources: prefer table name for schema lookup; fall back to
    # executing a TOP 0 query if only a query is provided.
    from etl1.config.models import SqlServerConnection

    if isinstance(conn_cfg, SqlServerConnection):
        from etl1.connectors.sqlserver import SqlServerConnector

        sql_conn = SqlServerConnector(conn_cfg)
        if step.source.table:
            return sql_conn.get_schema(step.source.table)
        # Query-only source: run TOP 0 to get columns + types
        assert step.source.query, "SQL source must have table or query"
        top0 = _wrap_top0(step.source.query)
        schema = _schema_from_query(sql_conn, top0)
        return schema

    # File sources
    return connector.get_schema(step.source.connection)


def get_dest_schema(step: StepConfig, pkg: PackageConfig) -> dict[str, str] | None:
    """Return {column: sql_type} for the destination table, or None if it doesn't exist."""
    conn_cfg = pkg.resolved_connections[step.destination.connection]
    connector = get_connector(conn_cfg)

    if not connector.table_exists(step.destination.table):
        return None

    return connector.get_schema(step.destination.table)


def _wrap_top0(query: str) -> str:
    """Wrap an arbitrary query so it returns 0 rows but preserves column metadata."""
    return f"SELECT TOP 0 * FROM ({query}) AS _etl1_schema_probe"


def _schema_from_query(connector, query: str) -> dict[str, str]:
    """Execute a TOP 0 query and derive the schema from the cursor description."""
    import pyodbc

    from etl1.connectors.sqlserver import _format_type

    with connector._connect() as conn:
        cursor = conn.cursor()
        cursor.execute(query)
        schema: dict[str, str] = {}
        for col in cursor.description:
            # col: (name, type_code, display_size, internal_size, precision, scale, null_ok)
            name = col[0]
            # Map pyodbc type codes back to SQL type names (best-effort)
            type_name = _pyodbc_type_to_sql(col[1], col[3], col[4], col[5])
            schema[name] = type_name
        return schema


def _pyodbc_type_to_sql(type_code, size: int, precision: int, scale: int) -> str:
    import pyodbc

    mapping = {
        str: f"NVARCHAR({size})" if size and size > 0 else "NVARCHAR(MAX)",
        int: "BIGINT",
        float: "FLOAT",
        bool: "BIT",
        bytes: f"VARBINARY({size})" if size and size > 0 else "VARBINARY(MAX)",
    }
    if type_code in mapping:
        return mapping[type_code]
    # datetime types
    type_name = getattr(type_code, "__name__", str(type_code))
    if "date" in type_name.lower():
        return "DATETIME2"
    if "decimal" in type_name.lower():
        return f"DECIMAL({precision},{scale})"
    return "NVARCHAR(MAX)"
