"""Profiling helpers.

* Footer stats are free: they come from Parquet metadata, no data is read.
* Column profiles run a DuckDB query that streams the file (only the one
  column is read) and are meant to run in a background thread.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from .source import Source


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
    return {
        "Rows": metadata.num_rows,
        "Row groups": metadata.num_row_groups,
        "Columns (leaf)": metadata.num_columns,
        "File size": human_bytes(file_size) if file_size is not None else "unknown",
        "Uncompressed data": human_bytes(comp),
        "Footer size": human_bytes(metadata.serialized_size),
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
@dataclass
class ColumnProfile:
    column: str
    metrics: dict[str, Any] = field(default_factory=dict)
    top_values: list[tuple[Any, int]] = field(default_factory=list)


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _quote_str(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


class ColumnProfiler:
    """Runs DuckDB over a Parquet source. Call :meth:`interrupt` from another thread to cancel."""

    def __init__(self, source: Source, memory_limit: str = "1GB", threads: int | None = None):
        import duckdb

        self.source = source
        self.con = duckdb.connect()
        self.con.execute(f"SET memory_limit={_quote_str(memory_limit)}")
        if threads:
            self.con.execute(f"SET threads={int(threads)}")
        if not source.is_local:
            # Let DuckDB read through the same fsspec filesystem (s3, gcs, azure, http, ...).
            self.con.register_filesystem(source.fs)
        self.relation = f"read_parquet({_quote_str(source.full_url)})"

    def interrupt(self) -> None:
        try:
            self.con.interrupt()
        except Exception:  # noqa: BLE001
            pass

    def close(self) -> None:
        self.con.close()

    def profile(self, column: str, dtype: pa.DataType, top_n: int = 10) -> ColumnProfile:
        col = _quote_ident(column)
        rel = self.relation
        is_nested = pa.types.is_nested(dtype)
        is_numeric = pa.types.is_integer(dtype) or pa.types.is_floating(dtype) or pa.types.is_decimal(dtype)
        is_string = pa.types.is_string(dtype) or pa.types.is_large_string(dtype)

        exprs = ["count(*)", f"count({col})"]
        names = ["Rows", "Non-null"]
        if not is_nested:
            exprs += [f"approx_count_distinct({col})", f"min({col})", f"max({col})"]
            names += ["Distinct (approx.)", "Min", "Max"]
        if is_numeric:
            exprs += [f"avg({col})", f"stddev_samp({col})", f"median({col})"]
            names += ["Mean", "Std dev", "Median"]
        if is_string:
            exprs += [f"min(length({col}))", f"max(length({col}))", f"avg(length({col}))"]
            names += ["Min length", "Max length", "Avg length"]
        if is_nested and (pa.types.is_list(dtype) or pa.types.is_large_list(dtype)):
            exprs += [f"avg(len({col}))", f"max(len({col}))"]
            names += ["Avg list length", "Max list length"]

        row = self.con.execute(f"SELECT {', '.join(exprs)} FROM {rel}").fetchone()
        metrics = dict(zip(names, row))
        total = metrics["Rows"] or 0
        metrics["Nulls"] = total - (metrics["Non-null"] or 0)
        metrics["Null %"] = round(100 * metrics["Nulls"] / total, 3) if total else 0.0

        flags = []
        if total and metrics["Nulls"] == total:
            flags.append("all null")
        if not is_nested and metrics.get("Distinct (approx.)") == 1 and metrics["Nulls"] == 0:
            flags.append("constant")
        metrics["Flags"] = ", ".join(flags) or "none"

        top: list[tuple[Any, int]] = []
        if not is_nested and top_n > 0:
            top = [
                (v, int(c))
                for v, c in self.con.execute(
                    f"SELECT {col} AS v, count(*) AS c FROM {rel} "
                    f"GROUP BY 1 ORDER BY c DESC LIMIT {int(top_n)}"
                ).fetchall()
            ]
        return ColumnProfile(column=column, metrics=metrics, top_values=top)
