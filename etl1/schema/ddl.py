"""DDL generation for SQL Server: CREATE TABLE and ALTER TABLE ADD COLUMN."""

from __future__ import annotations


def create_table(table: str, columns: dict[str, str], primary_key: list[str] | None = None) -> str:
    """Generate a CREATE TABLE statement.

    Args:
        table: Destination table name (may be schema-qualified).
        columns: {column_name: sql_type}
        primary_key: Optional list of PK column names.
    """
    col_defs: list[str] = []
    for col, col_type in columns.items():
        nullable = "" if (primary_key and col in primary_key) else " NULL"
        col_defs.append(f"    [{col}] {col_type}{nullable}")

    if primary_key:
        pk_cols = ", ".join(f"[{k}]" for k in primary_key)
        col_defs.append(f"    CONSTRAINT PK_{_sanitize(table)} PRIMARY KEY ({pk_cols})")

    cols_sql = ",\n".join(col_defs)
    return f"CREATE TABLE {table} (\n{cols_sql}\n)"


def add_column(table: str, column: str, col_type: str) -> str:
    """Generate ALTER TABLE ... ADD COLUMN."""
    return f"ALTER TABLE {table} ADD [{column}] {col_type} NULL"


def widen_column(table: str, column: str, new_type: str) -> str:
    """Generate ALTER TABLE ... ALTER COLUMN to widen a type."""
    return f"ALTER TABLE {table} ALTER COLUMN [{column}] {new_type} NULL"


def _sanitize(name: str) -> str:
    """Strip schema prefix and special chars for use in constraint names."""
    base = name.split(".")[-1]
    return "".join(c if c.isalnum() or c == "_" else "_" for c in base)
