"""Schema comparator: diff source vs destination and classify changes."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class ChangeKind(str, Enum):
    new_column = "new_column"           # in source, not in dest
    missing_column = "missing_column"   # in dest, not in source
    type_change = "type_change"         # same name, different type
    type_widening = "type_widening"     # same name, type widened (safe)


@dataclass
class SchemaChange:
    kind: ChangeKind
    column: str
    source_type: str | None = None
    dest_type: str | None = None
    message: str = ""


@dataclass
class SchemaDiff:
    changes: list[SchemaChange] = field(default_factory=list)

    @property
    def new_columns(self) -> list[SchemaChange]:
        return [c for c in self.changes if c.kind == ChangeKind.new_column]

    @property
    def missing_columns(self) -> list[SchemaChange]:
        return [c for c in self.changes if c.kind == ChangeKind.missing_column]

    @property
    def type_changes(self) -> list[SchemaChange]:
        return [c for c in self.changes if c.kind == ChangeKind.type_change]

    @property
    def type_widenings(self) -> list[SchemaChange]:
        return [c for c in self.changes if c.kind == ChangeKind.type_widening]

    @property
    def is_clean(self) -> bool:
        return not self.changes


def compare(
    source: dict[str, str],
    dest: dict[str, str],
    column_map: dict[str, str] | None = None,
) -> SchemaDiff:
    """Diff source schema against destination schema.

    column_map: optional {src_col → dest_col} overrides. Unmapped columns
    are matched by name (case-insensitive).
    """
    col_map = column_map or {}
    # Build reverse map: dest_name → src_name
    rev_map: dict[str, str] = {}
    for src_col, dest_col in col_map.items():
        rev_map[dest_col.lower()] = src_col

    # Normalise source columns applying the map
    mapped_source: dict[str, str] = {}  # dest_col_lower → type
    for src_col, src_type in source.items():
        dest_col = col_map.get(src_col, src_col)
        mapped_source[dest_col.lower()] = (dest_col, src_type)

    dest_lower = {k.lower(): (k, v) for k, v in dest.items()}

    diff = SchemaDiff()

    # New columns (in source, not in dest)
    for dest_col_lower, (dest_col, src_type) in mapped_source.items():
        if dest_col_lower not in dest_lower:
            diff.changes.append(
                SchemaChange(
                    kind=ChangeKind.new_column,
                    column=dest_col,
                    source_type=src_type,
                    message=f"Column '{dest_col}' exists in source ({src_type}) but not in destination",
                )
            )
        else:
            actual_dest_col, dest_type = dest_lower[dest_col_lower]
            if not _types_compatible(src_type, dest_type):
                kind = (
                    ChangeKind.type_widening
                    if _is_safe_widening(dest_type, src_type)
                    else ChangeKind.type_change
                )
                diff.changes.append(
                    SchemaChange(
                        kind=kind,
                        column=actual_dest_col,
                        source_type=src_type,
                        dest_type=dest_type,
                        message=(
                            f"Column '{actual_dest_col}': source type {src_type}, "
                            f"destination type {dest_type}"
                        ),
                    )
                )

    # Missing columns (in dest, not in source)
    for dest_col_lower, (dest_col, dest_type) in dest_lower.items():
        if dest_col_lower not in mapped_source:
            diff.changes.append(
                SchemaChange(
                    kind=ChangeKind.missing_column,
                    column=dest_col,
                    dest_type=dest_type,
                    message=f"Column '{dest_col}' exists in destination ({dest_type}) but not in source",
                )
            )

    return diff


# ---------------------------------------------------------------------------
# Type compatibility helpers
# ---------------------------------------------------------------------------

_NUMERIC_INT_TYPES = {"TINYINT", "SMALLINT", "INT", "INTEGER", "BIGINT"}
_FLOAT_TYPES = {"FLOAT", "REAL", "DOUBLE PRECISION"}
_STRING_TYPES = {"VARCHAR", "NVARCHAR", "CHAR", "NCHAR", "TEXT", "NTEXT"}


def _base_type(t: str) -> str:
    """Strip precision/scale to get base type name."""
    return t.split("(")[0].strip().upper()


def _types_compatible(src: str, dest: str) -> bool:
    """Return True if source data will fit into the destination type without issue."""
    if src.upper() == dest.upper():
        return True
    sb, db = _base_type(src), _base_type(dest)
    # Both integers → compatible (widening handled separately)
    if sb in _NUMERIC_INT_TYPES and db in _NUMERIC_INT_TYPES:
        return True
    # Float family
    if sb in _FLOAT_TYPES and db in _FLOAT_TYPES:
        return True
    # String family (length differences handled by DDL)
    if sb in _STRING_TYPES and db in _STRING_TYPES:
        return True
    return False


_INT_ORDER = ["TINYINT", "SMALLINT", "INT", "INTEGER", "BIGINT"]


def _is_safe_widening(dest: str, src: str) -> bool:
    """Return True if changing dest type to src type is a safe widening."""
    sb, db = _base_type(src), _base_type(dest)

    # Integer widening
    if sb in _INT_ORDER and db in _INT_ORDER:
        return _INT_ORDER.index(sb) >= _INT_ORDER.index(db)

    # VARCHAR/NVARCHAR length widening
    if sb in _STRING_TYPES and db in _STRING_TYPES:
        src_len = _extract_length(src)
        dest_len = _extract_length(dest)
        if src_len is None:  # MAX
            return True
        if dest_len is None:
            return False
        return src_len >= dest_len

    return False


def _extract_length(t: str) -> int | None:
    """Extract numeric length from e.g. VARCHAR(200), returns None for MAX."""
    if "(" not in t:
        return None
    inner = t[t.index("(") + 1 : t.index(")")].strip().upper()
    if inner == "MAX":
        return None
    try:
        return int(inner)
    except ValueError:
        return None
