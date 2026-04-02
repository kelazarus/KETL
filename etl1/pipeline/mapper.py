"""Column mapper: rename/filter DataFrame columns per step config."""

from __future__ import annotations

import logging

import pandas as pd

logger = logging.getLogger(__name__)


def apply_column_map(df: pd.DataFrame, column_map: dict[str, str]) -> pd.DataFrame:
    """Rename source columns to destination names per column_map.

    Columns not in the map pass through unchanged.
    """
    if not column_map:
        return df
    rename = {src: dest for src, dest in column_map.items() if src in df.columns}
    if rename:
        df = df.rename(columns=rename)
    return df


def align_to_dest(
    df: pd.DataFrame,
    dest_columns: list[str],
    step_name: str,
) -> pd.DataFrame:
    """Keep only columns present in dest_columns, add NULLs for any missing.

    This is the final alignment step before writing; dest_columns is the
    authoritative list derived from the (possibly just-created) destination table.
    """
    # Add missing columns as NULL
    for col in dest_columns:
        if col not in df.columns:
            # Case-insensitive match
            match = next((c for c in df.columns if c.lower() == col.lower()), None)
            if match:
                df = df.rename(columns={match: col})
            else:
                logger.debug("[%s] Adding NULL column '%s' for destination alignment", step_name, col)
                df[col] = None

    # Drop source columns not in destination
    extra = [c for c in df.columns if c not in dest_columns]
    if extra:
        logger.debug("[%s] Dropping source columns not in destination: %s", step_name, extra)
        df = df.drop(columns=extra)

    # Reorder to match destination
    return df[dest_columns]
