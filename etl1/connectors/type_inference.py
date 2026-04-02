"""Pandas dtype → SQL Server type mapping for file-based sources."""

from __future__ import annotations

import numpy as np


def pandas_dtype_to_sql(dtype) -> str:
    """Map a pandas/numpy dtype to a SQL Server column type string."""
    kind = np.dtype(dtype).kind  # 'i'=int, 'u'=uint, 'f'=float, 'O'=object, 'M'=datetime, 'b'=bool
    if kind in ("i", "u"):
        return "BIGINT"
    if kind == "f":
        return "FLOAT"
    if kind == "M":
        return "DATETIME2"
    if kind == "b":
        return "BIT"
    # Default: variable-length unicode string
    return "NVARCHAR(MAX)"
