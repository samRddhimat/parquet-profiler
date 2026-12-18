"""Deep column profiles: metrics, histogram, top values and data-quality flags.

Everything here streams. Each profile is a handful of DuckDB queries that read
only the one column (plus whatever the filter needs), skip row groups the
filter rules out, and keep their working memory under ``memory_limit``
(anything bigger, such as a GROUP BY over millions of distinct values, spills
to a private temp folder). Nothing is collected in Python except the small
results: a few dozen numbers, at most ``bins`` histogram counts and ``top_n``
values.

Footer statistics are used first: a column whose footer says it is all null,
or whose min equals its max with no nulls, is profiled without reading data.

A profile can be limited to the rows that match a filter (the same SQL
``WHERE`` text the filter bar uses). Footer statistics are then not used,
because they describe the whole file.

Call :meth:`ColumnProfiler.interrupt` from another thread to cancel, and
:meth:`ColumnProfiler.reset` before starting the next task.
"""

from __future__ import annotations

import math
import shutil
import tempfile
import threading
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Callable

import pyarrow as pa
import pyarrow.parquet as pq

from .source import Source
from .types import type_category

# thresholds for the quality flags
HIGH_NULL_RATIO = 0.5  # "mostly null" at or above this share of nulls
TYPE_OUTLIER_RATIO = 0.9  # text that parses as a number/date for at least this share has "type outliers"
NEAR_UNIQUE_RATIO = 0.98  # approx. distinct / rows at or above this looks like a key
DEFAULT_BINS = 20

# flag levels, most serious first
WARNING = "warning"
INFO = "info"


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def quote_str(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


# ----------------------------------------------------------------- results
@dataclass
class QualityFlag:
    level: str  # WARNING or INFO
    code: str  # short machine name, e.g. "all_null"
    message: str  # one line for people

    def __str__(self) -> str:
        return self.message


@dataclass
class Histogram:
    """Equal-width bins. ``edges`` has ``len(counts) + 1`` entries.

    ``kind`` says what the edges mean: ``"value"`` (numbers), ``"time"``
    (edges are datetimes), ``"length"`` (string or list lengths).
    """

    kind: str
    edges: list[Any]
    counts: list[int]
    integer: bool = False  # bins hold whole numbers (show "3" or "3–4" rather than "3.0–4.0")

    @property
    def total(self) -> int:
        return sum(self.counts)

    def label(self, i: int) -> str:
        lo, hi = self.edges[i], self.edges[i + 1]
        if self.kind == "time":
            fmt = "%Y-%m-%d" if (hi - lo) >= timedelta(days=1) else "%Y-%m-%d %H:%M"
            return f"{lo.strftime(fmt)} – {hi.strftime(fmt)}"
        if self.integer:
            a, b = int(lo), int(hi) - 1
            return f"{a:,}" if a >= b else f"{a:,}–{b:,}"
        return f"{_num(lo)} – {_num(hi)}"


def _num(x: float) -> str:
    if x == 0:
        return "0"
    ax = abs(x)
    if ax >= 1e6 or ax < 1e-3:
        return f"{x:.3g}"
    return f"{x:,.4f}".rstrip("0").rstrip(".")


@dataclass
class ColumnProfile:
    column: str
    metrics: dict[str, Any] = field(default_factory=dict)
    top_values: list[tuple[Any, int]] = field(default_factory=list)
    histogram: Histogram | None = None
    flags: list[QualityFlag] = field(default_factory=list)
    category: str = "other"  # type color category (number, text, ...)
    dtype: str = ""
    where: str = ""  # filter the profile was limited to ("" = whole file)
    from_footer: bool = False  # answered from metadata without reading data

    @property
    def rows(self) -> int:
        return int(self.metrics.get("Rows") or 0)

    @property
    def warnings(self) -> list[QualityFlag]:
        return [f for f in self.flags if f.level == WARNING]


# ---------------------------------------------------------------- helpers
def _kind(dtype: pa.DataType) -> str:
    """How to profile a column: numeric, temporal, text, boolean, list, nested, binary, other."""
    if pa.types.is_dictionary(dtype):
        dtype = dtype.value_type
    if pa.types.is_list(dtype) or pa.types.is_large_list(dtype) or pa.types.is_fixed_size_list(dtype):
        return "list"
    if pa.types.is_timestamp(dtype) or pa.types.is_date(dtype):
        return "temporal"
    cat = type_category(dtype)
    return {"number": "numeric", "text": "text", "boolean": "boolean", "nested": "nested", "binary": "binary"}.get(
        cat, "other"
    )


def _is_float(dtype: pa.DataType) -> bool:
    if pa.types.is_dictionary(dtype):
        dtype = dtype.value_type
    return pa.types.is_floating(dtype)


def nice_step(raw: float) -> float:
    """Round a bin width up to 1, 2, 2.5 or 5 times a power of ten."""
    if raw <= 0 or not math.isfinite(raw):
        return 1.0
    exp = math.floor(math.log10(raw))
    base = 10.0**exp
    for m in (1, 2, 2.5, 5, 10):
        if raw <= m * base * (1 + 1e-9):
            return m * base
    return 10 * base


def bin_layout(lo: float, hi: float, bins: int, integer: bool) -> tuple[float, float, int]:
    """Return ``(start, width, n_bins)`` covering ``[lo, hi]`` with readable edges."""
    bins = max(1, int(bins))
    if hi < lo:
        lo, hi = hi, lo
    if integer:
        span = int(hi) - int(lo) + 1
        if span <= bins:
            return float(int(lo)), 1.0, max(1, span)
        width = float(max(1, math.ceil(nice_step(span / bins))))
        start = math.floor(lo / width) * width
        return start, width, int(math.floor((hi - start) / width)) + 1
    if hi == lo:
        return lo, 1.0, 1
    width = nice_step((hi - lo) / bins)
    start = math.floor(lo / width) * width
    n = int(math.floor((hi - start) / width)) + 1
    return start, width, max(1, min(n, bins * 3))


_EPOCH = datetime(1970, 1, 1)


def _from_us(us: float) -> datetime:
    return _EPOCH + timedelta(microseconds=int(us))


def footer_column_info(metadata: pq.FileMetaData, column: str) -> dict[str, Any] | None:
    """Null count and min/max of a top-level leaf column from the footer, or None if not available."""
    schema = metadata.schema
    idx = None
    for ci in range(metadata.num_columns):
        if schema.column(ci).path == column:
            idx = ci
            break
    if idx is None:
        return None
    nulls = 0
    mn = mx = None
    have_minmax = True
    for rg in range(metadata.num_row_groups):
        st = metadata.row_group(rg).column(idx).statistics
        if st is None or not st.has_null_count:
            return None
        nulls += st.null_count
        if st.has_min_max:
            try:
                a, b = st.min, st.max
            except Exception:  # noqa: BLE001 - some logical types fail to decode
                have_minmax = False
                continue
            mn = a if mn is None else min(mn, a)
            mx = b if mx is None else max(mx, b)
        elif st.null_count < metadata.row_group(rg).num_rows:
            have_minmax = False
    return {"nulls": nulls, "min": mn if have_minmax else None, "max": mx if have_minmax else None,
            "has_minmax": have_minmax and mn is not None}


def _check_where(where: str, relation: str) -> None:
    """Refuse anything but one expression, exactly like the filter bar (raises QueryError)."""
    from .query import _check_single_select

    _check_single_select(f"SELECT 1 FROM {relation} WHERE ({where}\n)")


# ---------------------------------------------------------------- profiler
class ColumnProfiler:
    """Runs streaming profiles over a Parquet source with DuckDB.

    Safe to use from several worker threads: each call uses its own cursor.
    :meth:`interrupt` cancels every running call.
    """

    def __init__(self, source: Source, memory_limit: str = "512MB", threads: int | None = None,
                 metadata: pq.FileMetaData | None = None):
        import duckdb

        self.source = source
        self.metadata = metadata
        self.tmpdir = tempfile.mkdtemp(prefix="parquet-profiler-prof-")
        config = {"memory_limit": memory_limit, "temp_directory": self.tmpdir}
        if not threads and "memory" in source.protocols:
            # fsspec's in-memory filesystem hands every reader the same file object, so
            # parallel reads would interleave; real object stores don't have this problem
            threads = 1
        if threads:
            config["threads"] = int(threads)
        self.con = duckdb.connect(config=config)
        if not source.is_local:
            # read remote files through the same fsspec filesystem (s3, gcs, azure, http, ...)
            self.con.register_filesystem(source.fs)
        self.relation = source.scan_sql()
        self._lock = threading.Lock()
        self._active: set = set()
        self._cancel = threading.Event()
        self.progress_text = ""  # what a long multi-column run is doing, for the UI
        self.progress_fraction: float | None = None

    # ------------------------------------------------------------ plumbing
    def interrupt(self) -> None:
        self._cancel.set()
        with self._lock:
            curs = list(self._active)
        for cur in curs:
            try:
                cur.interrupt()
            except Exception:  # noqa: BLE001
                pass

    def reset(self) -> None:
        """Clear an earlier :meth:`interrupt` so the next call runs (call before starting a task)."""
        self._cancel.clear()
        self.progress_text = ""
        self.progress_fraction = None

    def _check_cancel(self) -> None:
        if self._cancel.is_set():
            raise InterruptedError("Profile interrupted")

    def _query(self, sql: str) -> list[tuple]:
        self._check_cancel()
        cur = self.con.cursor()
        with self._lock:
            self._active.add(cur)
        try:
            return cur.execute(sql).fetchall()
        finally:
            with self._lock:
                self._active.discard(cur)
            cur.close()

    def progress(self) -> float | None:
        """Percent done of the running query, or None if unknown."""
        with self._lock:
            curs = list(self._active)
        for cur in curs:
            try:
                p = float(cur.query_progress())
            except Exception:  # noqa: BLE001
                continue
            if p >= 0:
                return min(p, 100.0)
        return None

    def close(self) -> None:
        self.interrupt()
        try:
            self.con.close()
        except Exception:  # noqa: BLE001
            pass
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def _from(self, where: str) -> str:
        if where:
            return f"{self.relation} WHERE ({where}\n)"
        return self.relation

    # ------------------------------------------------------------- profile
    def profile(self, column: str, dtype: pa.DataType, top_n: int = 10, bins: int = DEFAULT_BINS,
                where: str = "") -> ColumnProfile:
        """Profile one top-level column (blocking: call from a worker thread)."""
        return self._profile(column, dtype, top_n, bins, where)

    def profile_many(self, columns: list[tuple[str, pa.DataType]], top_n: int = 10, bins: int = DEFAULT_BINS,
                     where: str = "", on_progress: Callable[[int, int, str], None] | None = None) -> list[ColumnProfile]:
        """Profile several columns one after another. Progress is also kept in ``progress_*``."""
        out = []
        n = len(columns)
        for i, (name, dtype) in enumerate(columns):
            self._check_cancel()
            self.progress_text = f"Profiling '{name}' ({i + 1} of {n})"
            self.progress_fraction = i / n if n else None
            if on_progress:
                on_progress(i, n, name)
            out.append(self._profile(name, dtype, top_n, bins, where))
        self.progress_fraction = 1.0
        return out

    def _profile(self, column: str, dtype: pa.DataType, top_n: int, bins: int, where: str) -> ColumnProfile:
        where = (where or "").strip()
        if where:
            _check_where(where, self.relation)
        kind = _kind(dtype)
        prof = ColumnProfile(column=column, category=type_category(dtype), dtype=str(dtype), where=where)

        if not where and self._from_footer(prof, column, dtype, kind, top_n, bins):
            return prof

        col = quote_ident(column)
        src = self._from(where)
        is_float = _is_float(dtype)
        x = f"CAST({col} AS DOUBLE)"  # numeric value used for stats and the histogram
        fin = f"isfinite({x})" if is_float else f"{col} IS NOT NULL"

        # ---- pass 1: one scan for all metrics
        exprs: list[tuple[str, str]] = [("Rows", "count(*)"), ("Non-null", f"count({col})")]
        if kind not in ("list", "nested"):
            exprs += [("Distinct (approx.)", f"approx_count_distinct({col})"),
                      ("Min", f"min({col})"), ("Max", f"max({col})")]
        if kind == "numeric":
            if is_float:
                exprs += [("Min", f"min({x}) FILTER (WHERE {fin})"), ("Max", f"max({x}) FILTER (WHERE {fin})"),
                          ("NaN", f"count(*) FILTER (WHERE isnan({x}))"),
                          ("Infinite", f"count(*) FILTER (WHERE isinf({x}))")]
            exprs += [("Mean", f"avg({x}) FILTER (WHERE {fin})"),
                      ("Std dev", f"stddev_samp({x}) FILTER (WHERE {fin})"),
                      ("_q", f"approx_quantile({x}, [0.25, 0.5, 0.75]) FILTER (WHERE {fin})"),
                      ("Zeros", f"count(*) FILTER (WHERE {x} = 0)"),
                      ("Negative", f"count(*) FILTER (WHERE {x} < 0)")]
        elif kind == "text":
            exprs += [("Min length", f"min(length({col}))"), ("Max length", f"max(length({col}))"),
                      ("Avg length", f"avg(length({col}))"),
                      ("Empty strings", f"count(*) FILTER (WHERE {col} = '')"),
                      ("Leading/trailing spaces", f"count(*) FILTER (WHERE {col} <> trim({col}))"),
                      ("_num_ok", f"count(TRY_CAST(nullif(trim({col}), '') AS DOUBLE))"),
                      ("_date_ok", f"count(TRY_CAST(nullif(trim({col}), '') AS TIMESTAMP))"),
                      ("_nonblank", f"count(nullif(trim({col}), ''))")]
        elif kind == "list":
            exprs += [("Min list length", f"min(len({col}))"), ("Max list length", f"max(len({col}))"),
                      ("Avg list length", f"avg(len({col}))"),
                      ("Empty lists", f"count(*) FILTER (WHERE len({col}) = 0)")]
        elif kind == "temporal":
            exprs += [("_lo", f"min(epoch_us({self._ts(col, dtype)}))"), ("_hi", f"max(epoch_us({self._ts(col, dtype)}))")]
        # later entries with the same name win (float min/max ignore NaN)
        names, sqls = [], []
        for name, sql in exprs:
            if name in names:
                sqls[names.index(name)] = sql
            else:
                names.append(name)
                sqls.append(sql)
        row = self._query(f"SELECT {', '.join(sqls)} FROM {src}")[0]
        raw = dict(zip(names, row))
        m = prof.metrics
        for k in names:
            if not k.startswith("_"):
                m[k] = raw[k]
        rows = int(m["Rows"] or 0)
        nonnull = int(m["Non-null"] or 0)
        m["Nulls"] = rows - nonnull
        if m.get("Distinct (approx.)") is not None:  # the estimate can overshoot slightly
            m["Distinct (approx.)"] = min(int(m["Distinct (approx.)"]), nonnull)
        m["Null %"] = round(100 * m["Nulls"] / rows, 3) if rows else 0.0
        q = raw.get("_q")
        if q:
            m["25th percentile (approx.)"], m["Median (approx.)"], m["75th percentile (approx.)"] = q
        if kind == "numeric":
            for k in ("NaN", "Infinite", "Zeros", "Negative"):
                if k in m and not m[k]:
                    m[k] = 0

        # ---- pass 2: histogram (and outliers for numbers)
        if nonnull and bins > 0:
            if kind == "numeric" and m.get("Min") is not None and m.get("Max") is not None:
                integer = pa.types.is_integer(dtype.value_type if pa.types.is_dictionary(dtype) else dtype)
                fences = None
                if q and None not in q:
                    iqr = q[2] - q[0]
                    fences = (q[0] - 1.5 * iqr, q[2] + 1.5 * iqr, q[0] - 3 * iqr, q[2] + 3 * iqr)
                prof.histogram, outl = self._histogram(x, fin, src, float(m["Min"]), float(m["Max"]),
                                                       bins, integer, "value", fences)
                if outl is not None:
                    m["Outliers (1.5×IQR)"], m["Extreme outliers (3×IQR)"] = outl
            elif kind == "temporal" and raw.get("_lo") is not None:
                e = f"epoch_us({self._ts(col, dtype)})"
                h, _ = self._histogram(e, f"{col} IS NOT NULL", src, float(raw["_lo"]), float(raw["_hi"]),
                                       bins, False, "time")
                prof.histogram = h
            elif kind == "text" and m.get("Max length") is not None:
                e = f"length({col})"
                prof.histogram, _ = self._histogram(e, f"{col} IS NOT NULL", src, float(m["Min length"]),
                                                    float(m["Max length"]), bins, True, "length")
            elif kind == "list" and m.get("Max list length") is not None:
                e = f"len({col})"
                prof.histogram, _ = self._histogram(e, f"{col} IS NOT NULL", src, float(m["Min list length"]),
                                                    float(m["Max list length"]), bins, True, "length")

        # ---- pass 3: top values
        if kind not in ("list", "nested") and top_n > 0 and rows:
            prof.top_values = [
                (v, int(c))
                for v, c in self._query(
                    f"SELECT {col} AS v, count(*) AS c FROM {src} GROUP BY 1 ORDER BY c DESC, v NULLS LAST "
                    f"LIMIT {int(top_n)}"
                )
            ]

        # ---- flags
        examples: list[Any] = []
        num_ok, date_ok, nonblank = raw.get("_num_ok") or 0, raw.get("_date_ok") or 0, raw.get("_nonblank") or 0
        if kind == "text" and nonblank:
            for ok, what, cast in ((num_ok, "numbers", "DOUBLE"), (date_ok, "dates", "TIMESTAMP")):
                if TYPE_OUTLIER_RATIO <= ok / nonblank < 1:
                    examples = [r[0] for r in self._query(
                        f"SELECT DISTINCT {col} FROM {src} WHERE nullif(trim({col}), '') IS NOT NULL "
                        f"AND TRY_CAST(trim({col}) AS {cast}) IS NULL LIMIT 5")]
                    prof.flags.append(QualityFlag(
                        WARNING, "type_outliers",
                        f"Type outliers: {ok / nonblank:.1%} of values are {what} but {nonblank - ok:,} are not, "
                        f"e.g. {', '.join(repr(e) for e in examples)}"))
                    break
            else:
                if num_ok == nonblank:
                    prof.flags.append(QualityFlag(INFO, "numbers_as_text", "Every value is a number stored as text"))
                elif date_ok == nonblank:
                    prof.flags.append(QualityFlag(INFO, "dates_as_text", "Every value is a date/time stored as text"))
        m["Source"] = "filtered scan" if where else "full scan"
        _order_metrics(m)
        prof.flags = _common_flags(prof, kind, rows, nonnull) + prof.flags
        m["Flags"] = ", ".join(f.code.replace("_", " ") for f in prof.warnings) or "none"
        return prof

    # --------------------------------------------------------- key skew
    def key_skew(self, columns: list[str], top_n: int = 20, where: str = ""):
        """How unevenly rows spread over the key ``columns`` (see ``core/skew.py``). Blocking."""
        from .skew import analyze

        return analyze(self, columns, top_n, where)

    # ------------------------------------------------------- row groups
    def row_group_stats(self, expr: str, first_rows: list[int], num_rows: int, where: str = "",
                        min_max: bool = True) -> list[dict[str, Any]]:
        """Exact stats of SQL expression ``expr`` in every row group, in one streaming scan.

        ``first_rows`` are the row groups' first row numbers. With ``where``, only
        matching rows count, so "Rows" says how many rows of each group match.
        Returns one dict per row group (groups with no matching rows included).
        """
        where = (where or "").strip()
        if where:
            _check_where(where, self.relation)
        n = len(first_rows)
        if n == 0:
            return []
        rel = self.source.scan_sql(row_numbers=True)
        sizes = [b - a for a, b in zip(first_rows, first_rows[1:] + [num_rows])]
        aggs = ["count(*)", "count(_x)"]
        names = ["Rows", "Non-null"]
        if min_max:
            aggs += ["min(_x)", "max(_x)", "approx_count_distinct(_x)"]
            names += ["Min", "Max", "Distinct (approx.)"]
        filt = f" WHERE ({where}\n)" if where else ""
        inner = f"SELECT {expr} AS _x, {self.source.row_number_sql} AS _r FROM {rel}{filt}"
        if n == 1 or len(set(sizes[:-1])) == 1 and sizes[-1] <= sizes[0]:
            # every group but the last has the same size: the group is plain arithmetic
            size = max(1, sizes[0])
            sql = f"SELECT _r // {size} AS g, {', '.join(aggs)} FROM ({inner}) GROUP BY 1"
        else:
            # uneven groups: a range join against a small table of group bounds
            starts = ", ".join(str(x) for x in first_rows)
            ends = ", ".join(str(x) for x in first_rows[1:] + [num_rows])
            sql = (f"WITH b AS (SELECT unnest(range({n})) AS g, unnest([{starts}]) AS lo, unnest([{ends}]) AS hi) "
                   f"SELECT b.g, {', '.join(aggs)} FROM ({inner}) t JOIN b ON t._r >= b.lo AND t._r < b.hi "
                   f"GROUP BY 1")
        out = [dict.fromkeys(names, None) | {"Rows": 0, "Non-null": 0} for _ in range(n)]
        for r in self._query(sql):
            g = int(r[0])
            if 0 <= g < n:
                out[g] = dict(zip(names, r[1:]))
        for d in out:
            d["Nulls"] = (d["Rows"] or 0) - (d["Non-null"] or 0)
            if d.get("Distinct (approx.)") is not None:  # the estimate can overshoot slightly
                d["Distinct (approx.)"] = min(d["Distinct (approx.)"], d["Non-null"])
        return out

    # ----------------------------------------------------------- footer
    def _from_footer(self, prof: ColumnProfile, column: str, dtype: pa.DataType, kind: str,
                     top_n: int, bins: int) -> bool:
        """Answer from metadata when the footer already settles it (all null, or constant)."""
        md = self.metadata
        if md is None or kind in ("list", "nested") or self.source.has_deletes:
            return False  # (a table's footers also count its deleted rows)
        info = footer_column_info(md, column)
        if info is None:
            return False
        rows = md.num_rows
        m = prof.metrics
        if rows and info["nulls"] == rows:
            m.update({"Rows": rows, "Non-null": 0, "Nulls": rows, "Null %": 100.0})
            if top_n > 0:
                prof.top_values = [(None, rows)]
        elif (rows and info["nulls"] == 0 and info["has_minmax"] and info["min"] == info["max"]
              and not _is_float(dtype)):
            v = info["min"]
            m.update({"Rows": rows, "Non-null": rows, "Distinct (approx.)": 1, "Min": v, "Max": v,
                      "Nulls": 0, "Null %": 0.0})
            if top_n > 0:
                prof.top_values = [(v, rows)]
        else:
            return False
        prof.from_footer = True
        m["Source"] = "footer statistics (no data read)"
        prof.flags = _common_flags(prof, kind, rows, int(m["Non-null"]))
        m["Flags"] = ", ".join(f.code.replace("_", " ") for f in prof.warnings) or "none"
        return True

    # -------------------------------------------------------- histogram
    @staticmethod
    def _ts(col: str, dtype: pa.DataType) -> str:
        return f"CAST({col} AS TIMESTAMP)" if pa.types.is_date(dtype) else col

    def _histogram(self, expr: str, valid: str, src: str, lo: float, hi: float, bins: int, integer: bool,
                   kind: str, fences: tuple | None = None) -> tuple[Histogram, tuple[int, int] | None]:
        if kind == "time":  # plain equal-width bins from the first to the last timestamp
            n = max(1, int(bins)) if hi > lo else 1
            start, width = lo, ((hi - lo) / n if hi > lo else 1.0)
        else:
            start, width, n = bin_layout(lo, hi, bins, integer)
        b = f"least(greatest(floor((_x - {start!r}) / {width!r}), 0), {n - 1})::BIGINT"
        extra = ""
        if fences:
            f1, f2, f3, f4 = (repr(float(f)) for f in fences)
            extra = (f", count(*) FILTER (WHERE _x < {f1} OR _x > {f2}),"
                     f" count(*) FILTER (WHERE _x < {f3} OR _x > {f4})")
        joiner = " AND " if " WHERE " in src else " WHERE "
        sql = (f"SELECT {b} AS b, count(*) AS c{extra} FROM (SELECT {expr} AS _x FROM {src}{joiner}{valid}) "
               f"GROUP BY 1 ORDER BY 1")
        counts = [0] * n
        o1 = o2 = 0
        for r in self._query(sql):
            counts[int(r[0])] = int(r[1])
            if fences:
                o1 += int(r[2])
                o2 += int(r[3])
        edges: list[Any] = [start + i * width for i in range(n + 1)]
        if kind == "time":
            edges = [_from_us(e) for e in edges]
        return Histogram(kind=kind, edges=edges, counts=counts, integer=integer), ((o1, o2) if fences else None)


_FIRST = ("Rows", "Non-null", "Nulls", "Null %", "Distinct (approx.)", "Min", "Max")


def _order_metrics(m: dict[str, Any]) -> None:
    """Put the common metrics first, in a fixed order (in place)."""
    items = [(k, m[k]) for k in _FIRST if k in m] + [(k, v) for k, v in m.items() if k not in _FIRST]
    m.clear()
    m.update(items)


def _common_flags(prof: ColumnProfile, kind: str, rows: int, nonnull: int) -> list[QualityFlag]:
    m = prof.metrics
    flags: list[QualityFlag] = []
    nulls = rows - nonnull
    if not rows:
        return [QualityFlag(INFO, "no_rows", "No rows" + (" match the filter" if prof.where else ""))]
    if nonnull == 0:
        flags.append(QualityFlag(WARNING, "all_null", "All null: the column has no values"))
        return flags
    if nulls / rows >= HIGH_NULL_RATIO:
        flags.append(QualityFlag(WARNING, "high_nulls", f"Mostly null: {nulls / rows:.1%} of rows are null"))
    if kind not in ("list", "nested") and m.get("Min") is not None and m.get("Min") == m.get("Max"):
        if nulls == 0:
            flags.append(QualityFlag(WARNING, "constant", f"Constant: every row is {m['Min']!r}"))
        else:
            flags.append(QualityFlag(INFO, "single_value", f"Only one value ({m['Min']!r}) besides nulls"))
    if m.get("NaN"):
        flags.append(QualityFlag(WARNING, "nan", f"{m['NaN']:,} NaN values"))
    if m.get("Infinite"):
        flags.append(QualityFlag(WARNING, "infinite", f"{m['Infinite']:,} infinite values"))
    if m.get("Empty strings"):
        flags.append(QualityFlag(WARNING, "empty_strings", f"{m['Empty strings']:,} empty strings"))
    if m.get("Leading/trailing spaces"):
        flags.append(QualityFlag(INFO, "padded", f"{m['Leading/trailing spaces']:,} values have leading or trailing spaces"))
    if m.get("Extreme outliers (3×IQR)"):
        flags.append(QualityFlag(INFO, "outliers", f"{m['Extreme outliers (3×IQR)']:,} extreme values (beyond 3×IQR)"))
    d = m.get("Distinct (approx.)")
    if d and nulls == 0 and rows > 1 and d >= NEAR_UNIQUE_RATIO * rows and kind not in ("boolean", "list", "nested"):
        flags.append(QualityFlag(INFO, "unique", "Looks unique (possible key)"))
    return flags


def footer_flags(stats, num_rows: int) -> list[QualityFlag]:
    """Quick quality flags for one leaf column from footer stats alone (no data read).

    ``stats`` is a :class:`~parquet_profiler.core.stats.FooterColumnStats`. Only flat
    columns are judged (a leaf inside a list has more values than the file has rows).
    """
    if not num_rows or stats.null_count is None or stats.num_values != num_rows:
        return []
    nulls = stats.null_count
    if nulls == num_rows:
        return [QualityFlag(WARNING, "all_null", "All null")]
    flags = []
    if nulls / num_rows >= HIGH_NULL_RATIO:
        flags.append(QualityFlag(WARNING, "high_nulls", f"Mostly null ({nulls / num_rows:.0%})"))
    if stats.min is not None and stats.min == stats.max and stats.physical_type not in ("FLOAT", "DOUBLE"):
        if nulls == 0:
            flags.append(QualityFlag(WARNING, "constant", "Constant"))
        else:
            flags.append(QualityFlag(INFO, "single_value", "One value besides nulls"))
    return flags
