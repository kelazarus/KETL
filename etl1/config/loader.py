"""YAML config loading and validation."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

from etl1.config.models import (
    ConnectorType,
    CsvConnection,
    JsonConnection,
    PackageConfig,
    SqlServerConnection,
)


def _resolve_connection(name: str, raw: dict[str, Any]):
    """Parse a raw connection dict into the appropriate typed model."""
    ctype = raw.get("type")
    if ctype == ConnectorType.sqlserver or ctype == "sqlserver":
        return SqlServerConnection(**raw)
    if ctype == ConnectorType.csv or ctype == "csv":
        return CsvConnection(**raw)
    if ctype == ConnectorType.json or ctype == "json":
        return JsonConnection(**raw)
    raise ValueError(
        f"Connection '{name}': unknown type '{ctype}'. "
        "Expected: sqlserver | csv | json"
    )


def load(path: str | Path) -> PackageConfig:
    """Load and fully validate a package YAML file.

    Raises:
        FileNotFoundError: if the file does not exist.
        yaml.YAMLError: if the file is not valid YAML.
        pydantic.ValidationError: if the config structure is invalid.
        ValueError: if semantic constraints are violated (e.g. unknown connection refs).
    """
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(f"Config file not found: {path}")

    with path.open(encoding="utf-8") as fh:
        raw = yaml.safe_load(fh)

    pkg = PackageConfig(**raw)

    # Resolve typed connection models
    for conn_name, conn_raw in (pkg.connections or {}).items():
        pkg.resolved_connections[conn_name] = _resolve_connection(conn_name, conn_raw)

    # Validate connection references in steps
    known = set(pkg.resolved_connections.keys())
    for step in pkg.steps:
        for ref, label in [
            (step.source.connection, "source.connection"),
            (step.destination.connection, "destination.connection"),
        ]:
            if ref not in known:
                raise ValueError(
                    f"Step '{step.name}': {label} references unknown connection '{ref}'. "
                    f"Known connections: {sorted(known)}"
                )

    if pkg.package.audit_connection and pkg.package.audit_connection not in known:
        raise ValueError(
            f"package.audit_connection references unknown connection "
            f"'{pkg.package.audit_connection}'"
        )

    # Validate depends_on references
    step_names = {s.name for s in pkg.steps}
    for step in pkg.steps:
        for dep in step.depends_on:
            if dep not in step_names:
                raise ValueError(
                    f"Step '{step.name}': depends_on references unknown step '{dep}'"
                )

    return pkg
