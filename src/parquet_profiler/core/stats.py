"""Profiling helpers.

* Footer stats are free: they come from Parquet metadata, no data is read.
* Column profiles (histogram, top values, quality flags) live in
  ``core/profile.py`` and run in a background thread.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import pyarrow.parquet as pq



# ---------------------------------------------------------------- footer stats
@dataclass
class FooterColumnStats:
    path: str
    physical_type: str
    logical_type: str
    compression: str
    encodings: str
    null_count: int | None
    min: Any
    max: Any
    num_values: int
    compressed_bytes: int
    uncompressed_bytes: int


def _safe_min(a, b):
    if a is None:
        return b
    if b is None:
        return a
    try:
        return b if b < a else a
    except TypeError:
        return a


def _safe_max(a, b):
    if a is None:
        return b
    if b is None:
        return a
    try:
        return b if b > a else a
    except TypeError:
        return a


def footer_column_stats(metadata: pq.FileMetaData) -> list[FooterColumnStats]:
    """Aggregate per-row-group column chunk statistics into one row per leaf column."""
    out: list[FooterColumnStats] = []
    schema = metadata.schema
    for ci in range(metadata.num_columns):
        col_schema = schema.column(ci)
        nulls: int | None = 0
        mn = mx = None
        num_values = comp = uncomp = 0
        compressions, encodings = set(), set()
        for rg in range(metadata.num_row_groups):
            chunk = metadata.row_group(rg).column(ci)
            num_values += chunk.num_values
            comp += chunk.total_compressed_size
            uncomp += chunk.total_uncompressed_size
            compressions.add(str(chunk.compression))
            encodings.update(str(e) for e in chunk.encodings)
            st = chunk.statistics
            if st is None or not st.has_null_count:
                nulls = None
            elif nulls is not None:
                nulls += st.null_count
            if st is not None and st.has_min_max:
                try:
                    mn, mx = _safe_min(mn, st.min), _safe_max(mx, st.max)
                except Exception:  # noqa: BLE001 - some logical types fail to decode
                    pass
        logical = str(col_schema.logical_type)
        out.append(
            FooterColumnStats(
                path=col_schema.path,
                physical_type=str(col_schema.physical_type),
                logical_type="" if logical == "None" else logical,
                compression=", ".join(sorted(compressions)),
                encodings=", ".join(sorted(encodings)),
                null_count=nulls,
                min=mn,
                max=mx,
                num_values=num_values,
                compressed_bytes=comp,
                uncompressed_bytes=uncomp,
            )
        )
    return out


def file_summary(metadata: pq.FileMetaData, file_size: int | None = None) -> dict[str, Any]:
    comp = sum(metadata.row_group(i).total_byte_size for i in range(metadata.num_row_groups))
    out = {"Files": metadata.num_files} if hasattr(metadata, "num_files") else {}
    return out | {
        "Rows": metadata.num_rows,
        "Row groups": metadata.num_row_groups,
        "Columns (leaf)": metadata.num_columns,
        ("File size" if not out else "Total size"): human_bytes(file_size) if file_size is not None else "unknown",
        "Uncompressed data": human_bytes(comp),
        ("Footer size" if not out else "Footer size (all files)"): human_bytes(metadata.serialized_size),
        "Format version": metadata.format_version,
        "Created by": metadata.created_by or "",
    }


def row_group_summary(metadata: pq.FileMetaData) -> list[dict[str, Any]]:
    rows = []
    for i in range(metadata.num_row_groups):
        rg = metadata.row_group(i)
        comp = sum(rg.column(c).total_compressed_size for c in range(rg.num_columns))
        rows.append(
            {
                "Row group": i,
                "Rows": rg.num_rows,
                "Compressed": comp,
                "Uncompressed": rg.total_byte_size,
            }
        )
    return rows


def human_bytes(n: int | float | None) -> str:
    if n is None:
        return ""
    n = float(n)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(n) < 1024 or unit == "TB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} PB"


# ------------------------------------------------------------ column profiling
# The profiler moved to core/profile.py in v0.3; these names stay importable from here.
from .profile import ColumnProfile, ColumnProfiler, Histogram, QualityFlag  # noqa: E402,F401
