"""Row-group view: what each row group holds, from the footer, plus an optional exact scan.

The footer already says, for every row group, how many rows it has, how big it
is, and (for each column chunk) its null count, min and max. That is shown
instantly. :meth:`ColumnProfiler.row_group_stats` (in ``profile.py``) adds an
exact per-group scan of one column with DuckDB, which can also count how many
rows of each group match the active filter.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import pyarrow.parquet as pq


@dataclass
class RowGroupInfo:
    index: int
    first_row: int  # row number of the group's first row in the file
    rows: int
    compressed: int
    uncompressed: int

    @property
    def ratio(self) -> float | None:
        return self.uncompressed / self.compressed if self.compressed else None


@dataclass
class ChunkStats:
    """One column chunk (one column in one row group), from the footer."""

    row_group: int
    nulls: int | None
    min: Any
    max: Any
    has_min_max: bool
    distinct: int | None
    compressed: int
    uncompressed: int
    encodings: str
    codec: str


def row_group_infos(metadata: pq.FileMetaData) -> list[RowGroupInfo]:
    out, first = [], 0
    for i in range(metadata.num_row_groups):
        rg = metadata.row_group(i)
        comp = sum(rg.column(c).total_compressed_size for c in range(rg.num_columns))
        uncomp = sum(rg.column(c).total_uncompressed_size for c in range(rg.num_columns))
        out.append(RowGroupInfo(i, first, rg.num_rows, comp, uncomp))
        first += rg.num_rows
    return out


def leaf_paths(metadata: pq.FileMetaData) -> list[str]:
    return [metadata.schema.column(i).path for i in range(metadata.num_columns)]


def chunk_stats(metadata: pq.FileMetaData, path: str) -> list[ChunkStats]:
    """Footer stats of leaf column ``path`` (e.g. ``amount`` or ``address.city``) in every row group."""
    paths = leaf_paths(metadata)
    if path not in paths:
        raise KeyError(path)
    ci = paths.index(path)
    out = []
    for i in range(metadata.num_row_groups):
        ch = metadata.row_group(i).column(ci)
        st = ch.statistics
        mn = mx = None
        has = False
        if st is not None and st.has_min_max:
            try:
                mn, mx, has = st.min, st.max, True
            except Exception:  # noqa: BLE001 - some logical types fail to decode
                pass
        out.append(ChunkStats(
            row_group=i,
            nulls=st.null_count if st is not None and st.has_null_count else None,
            min=mn,
            max=mx,
            has_min_max=has,
            distinct=st.distinct_count if st is not None and st.has_distinct_count else None,
            compressed=ch.total_compressed_size,
            uncompressed=ch.total_uncompressed_size,
            encodings=", ".join(sorted(str(e) for e in ch.encodings)),
            codec=str(ch.compression),
        ))
    return out


def scan_expression(path: str, top_level: list[str], struct_columns: set[str]) -> tuple[str, bool] | None:
    """SQL for leaf ``path`` and whether min/max make sense for it.

    ``amount`` -> ``"amount"``; ``address.city`` (a struct field) -> ``"address"."city"``.
    Leaves inside lists or maps are scanned as their top-level column (counts only).
    Returns None if the path can't be mapped.
    """
    from .profile import quote_ident

    if path in top_level:
        return quote_ident(path), True
    head = next((c for c in sorted(top_level, key=len, reverse=True) if path.startswith(c + ".")), None)
    if head is None:
        return None
    rest = path[len(head) + 1:].split(".")
    if head in struct_columns and not {"list", "key_value"} & set(rest):
        return ".".join([quote_ident(head)] + [quote_ident(p) for p in rest]), True
    return quote_ident(head), False
