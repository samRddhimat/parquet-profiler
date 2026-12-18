"""Filtered and sorted views of a Parquet file, built with DuckDB.

A *view* is the file seen through a SQL ``WHERE`` clause and/or an ``ORDER BY``.
When the user applies one, :meth:`QueryEngine.run` (call it from a worker
thread) asks DuckDB to:

1. scan the Parquet file, reading only the columns that are shown or used in
   the filter, and skipping row groups whose min/max statistics rule them out;
2. keep the matching rows, sort them if asked (DuckDB sorts out of core);
3. write the result into a table in a DuckDB database file in a private temp
   folder on local disk.

DuckDB's ``memory_limit`` caps the RAM this takes; anything bigger spills to
that temp folder. The result is then read back in blocks of ``block_size``
rows, held in a small LRU cache, exactly like :class:`ParquetReader` does for
the raw file. :class:`QueryResult` offers the same block interface, so the table
model can show either one.

Exports stream straight from DuckDB to the output file (``COPY ... TO``) and
never pass through Python.
"""

from __future__ import annotations

import os
import re
import shutil
import tempfile
import threading
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Iterator

import pyarrow as pa

from .source import Source

FILE_ROW = "__file_row"  # hidden column holding each row's position in the original file
BlockKey = tuple[int, int]  # (0, block_index) - same shape as ParquetReader keys

EXPORT_FORMATS = ("csv", "parquet")


class QueryError(ValueError):
    """The filter or sort could not be turned into a single safe SELECT."""


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def quote_str(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


@dataclass(frozen=True)
class SortKey:
    column: str
    ascending: bool = True

    def sql(self) -> str:
        return f"{quote_ident(self.column)} {'ASC' if self.ascending else 'DESC'} NULLS LAST"


@dataclass(frozen=True)
class ViewSpec:
    """What the user asked for: a WHERE expression and sort keys (both optional)."""

    where: str = ""
    sort: tuple[SortKey, ...] = field(default_factory=tuple)

    @property
    def is_identity(self) -> bool:
        """True when the view is the plain file (no filter, no sort)."""
        return not self.clean_where and not self.sort

    @property
    def clean_where(self) -> str:
        w = self.where.strip().rstrip(";").strip()
        # accept "WHERE x > 1" as well as "x > 1"
        return re.sub(r"^where\s+", "", w, flags=re.IGNORECASE)

    def describe(self) -> str:
        parts = []
        if self.clean_where:
            parts.append(f"WHERE {self.clean_where}")
        if self.sort:
            parts.append("ORDER BY " + ", ".join(f"{k.column} {'ASC' if k.ascending else 'DESC'}" for k in self.sort))
        return " ".join(parts) or "all rows"


def _to_arrow(rel) -> pa.Table:
    """Fetch a DuckDB relation/result as a pyarrow Table on DuckDB 1.x and 2.x."""
    for name in ("to_arrow_table", "fetch_arrow_table", "arrow"):
        fn = getattr(rel, name, None)
        if fn is not None:
            out = fn()
            return out.read_all() if isinstance(out, pa.RecordBatchReader) else out
    raise RuntimeError("This DuckDB version cannot return Arrow tables")


def _check_single_select(sql: str) -> None:
    """Refuse anything that is not exactly one SELECT (e.g. ``1=1); DROP ...``)."""
    import duckdb

    extract = getattr(duckdb, "extract_statements", None)
    if extract is None:  # very old DuckDB: fall back to a coarse check
        if ";" in sql:
            raise QueryError("Semicolons are not allowed in the filter")
        return
    try:
        stmts = extract(sql)
    except Exception as exc:  # noqa: BLE001 - parser error, show it to the user
        raise QueryError(_first_line(str(exc))) from exc
    if len(stmts) != 1 or getattr(stmts[0].type, "name", "") != "SELECT":
        raise QueryError("The filter must be a single expression (no ';' or extra statements)")


def _first_line(msg: str) -> str:
    msg = msg.strip()
    return msg.splitlines()[0] if msg else "error"


class QueryEngine:
    """Runs filters, sorts and exports for one Parquet source.

    Holds one DuckDB database file in a private temp folder, removed by
    :meth:`close`. Safe to use from several threads: each operation uses its own
    DuckDB cursor.
    """

    def __init__(
        self,
        source: Source,
        all_columns: list[str],
        memory_limit: str = "512MB",
        threads: int | None = None,
        temp_root: str | None = None,
    ):
        import duckdb

        self.source = source
        self.all_columns = list(all_columns)
        self.memory_limit = memory_limit
        self.threads = threads
        self.tmpdir = tempfile.mkdtemp(prefix="parquet-profiler-", dir=temp_root)
        config = {
            "memory_limit": memory_limit,
            "temp_directory": os.path.join(self.tmpdir, "spill"),  # where big sorts spill
            "preserve_insertion_order": True,  # results keep file order unless sorted
        }
        if threads:
            config["threads"] = int(threads)
        self.con = duckdb.connect(os.path.join(self.tmpdir, "views.duckdb"), config=config)
        if not source.is_local:
            # read remote files through the same fsspec filesystem (s3, gcs, azure, http, ...)
            self.con.register_filesystem(source.fs)
        self._lock = threading.Lock()
        self._active: set = set()  # cursors currently running a long query
        self._counter = 0
        # A column called "file_row_number" would clash with DuckDB's virtual column.
        # (and "filename", which multi-file datasets use to number rows across files)
        self.has_row_numbers = "file_row_number" not in self.all_columns and not (
            source.is_dataset and "filename" in self.all_columns)

    # ---------------------------------------------------------------- cursors
    def _cursor(self):
        cur = self.con.cursor()
        for stmt in ("SET enable_progress_bar=true", "SET enable_progress_bar_print=false", "SET progress_bar_time=0"):
            try:
                cur.execute(stmt)
            except Exception:  # noqa: BLE001 - progress is a nicety
                pass
        return cur

    def _run_long(self, fn):
        """Run ``fn(cursor)`` while registering the cursor for progress/interrupt."""
        cur = self._cursor()
        with self._lock:
            self._active.add(cur)
        try:
            return fn(cur)
        finally:
            with self._lock:
                self._active.discard(cur)
            cur.close()

    def interrupt(self) -> None:
        """Cancel every running filter/sort/export (call from any thread)."""
        with self._lock:
            curs = list(self._active)
        for cur in curs:
            try:
                cur.interrupt()
            except Exception:  # noqa: BLE001
                pass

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

    @property
    def busy(self) -> bool:
        with self._lock:
            return bool(self._active)

    # -------------------------------------------------------------------- SQL
    @property
    def relation(self) -> str:
        return self.source.scan_sql(row_numbers=self.has_row_numbers)

    def select_sql(self, spec: ViewSpec, columns: list[str]) -> str:
        unknown = [c for c in columns if c not in self.all_columns]
        unknown += [k.column for k in spec.sort if k.column not in self.all_columns]
        if unknown:
            raise QueryError(f"Unknown columns: {unknown}")
        if not columns:
            raise QueryError("Select at least one column")
        cols = [quote_ident(c) for c in columns]
        if self.has_row_numbers:
            cols.append(f"{self.source.row_number_sql} AS {FILE_ROW}")
        sql = f"SELECT {', '.join(cols)} FROM {self.relation}"
        where = spec.clean_where
        if where:
            sql += f" WHERE ({where}\n)"  # newline closes any trailing "--" comment
        if spec.sort:
            keys = [k.sql() for k in spec.sort]
            if self.has_row_numbers:
                keys.append(self.source.row_number_sql)  # stable: ties keep file order
            sql += " ORDER BY " + ", ".join(keys)
        elif self.source.has_deletes and self.has_row_numbers:
            sql += f" ORDER BY {self.source.row_number_sql}"  # the anti join doesn't keep file order
        _check_single_select(sql)
        return sql

    def validate(self, spec: ViewSpec, columns: list[str]) -> None:
        """Check syntax and column names without reading data (reads the footer only)."""
        sql = self.select_sql(spec, columns)
        cur = self.con.cursor()
        try:
            cur.execute(f"DESCRIBE {sql}").fetchall()
        except Exception as exc:  # noqa: BLE001
            raise QueryError(_first_line(str(exc))) from exc
        finally:
            cur.close()

    # -------------------------------------------------------------------- run
    def run(self, spec: ViewSpec, columns: list[str], block_size: int = 5_000, cache_blocks: int = 32) -> "QueryResult":
        """Build the view (blocking - call from a worker thread). Cancel with :meth:`interrupt`."""
        sql = self.select_sql(spec, columns)
        with self._lock:
            self._counter += 1
            table = f"view_{self._counter}"

        def build(cur):
            cur.execute(f"CREATE TABLE {table} AS {sql}")
            return cur.execute(f"SELECT count(*) FROM {table}").fetchone()[0]

        try:
            n = self._run_long(build)
        except Exception as exc:  # noqa: BLE001
            self.drop_table(table)
            if "interrupt" in str(exc).lower():
                raise
            raise QueryError(_first_line(str(exc))) from exc
        return QueryResult(self, table, spec, list(columns), int(n), block_size, cache_blocks)

    def drop_table(self, table: str) -> None:
        try:
            cur = self.con.cursor()
            cur.execute(f"DROP TABLE IF EXISTS {table}")
            cur.close()
        except Exception:  # noqa: BLE001 - engine may already be closed
            pass

    # ----------------------------------------------------------------- export
    def export(self, path: str, fmt: str, columns: list[str], result: "QueryResult | None" = None) -> int:
        """Stream the current view to ``path`` as CSV or Parquet. Returns rows written.

        With ``result`` the filtered/sorted rows are exported in view order;
        without it, the whole file (only ``columns``) is copied.
        """
        fmt = fmt.lower()
        if fmt not in EXPORT_FORMATS:
            raise ValueError(f"Unsupported format: {fmt}")
        cols = ", ".join(quote_ident(c) for c in columns)
        if result is not None:
            # rowid is insertion order, which is the view's order
            src = f"SELECT {cols} FROM {result.table} ORDER BY rowid"
        elif self.source.has_deletes and self.has_row_numbers:
            src = f"SELECT {cols} FROM {self.source.scan_sql(True)} ORDER BY {self.source.row_number_sql}"
        else:
            src = f"SELECT {cols} FROM {self.source.scan_sql()}"
        opts = "FORMAT csv, HEADER true" if fmt == "csv" else "FORMAT parquet, COMPRESSION zstd"
        sql = f"COPY ({src}) TO {quote_str(os.path.abspath(path))} ({opts})"

        def do(cur):
            cur.execute(sql)
            row = cur.fetchone()
            return int(row[0]) if row and row[0] is not None else -1

        try:
            return self._run_long(do)
        except Exception:
            try:
                os.remove(path)  # don't leave half-written files behind
            except OSError:
                pass
            raise

    # ------------------------------------------------------------------ close
    def close(self) -> None:
        self.interrupt()
        try:
            self.con.close()
        except Exception:  # noqa: BLE001
            pass
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def disk_usage(self) -> int:
        total = 0
        for root, _, files in os.walk(self.tmpdir):
            for f in files:
                try:
                    total += os.path.getsize(os.path.join(root, f))
                except OSError:
                    pass
        return total


class QueryResult:
    """A built view, read back in cached blocks. Same block API as ParquetReader."""

    def __init__(self, engine: QueryEngine, table: str, spec: ViewSpec, columns: list[str],
                 num_rows: int, block_size: int, cache_blocks: int):
        self.engine = engine
        self.table = table
        self.spec = spec
        self._columns = columns
        self.num_rows = num_rows
        self.block_size = block_size
        self.cache_blocks = max(1, cache_blocks)
        self.has_row_numbers = engine.has_row_numbers
        self._cache: OrderedDict[BlockKey, pa.Table] = OrderedDict()
        self._lock = threading.RLock()
        self._io_lock = threading.Lock()
        self._cur = None
        self.blocks_read = 0
        self.closed = False

    @property
    def columns(self) -> list[str]:
        return list(self._columns)

    # ---------------------------------------------------------- addressing
    def locate(self, row: int) -> tuple[BlockKey, int]:
        if not 0 <= row < self.num_rows:
            raise IndexError(row)
        return (0, row // self.block_size), row % self.block_size

    def block_row_range(self, key: BlockKey) -> tuple[int, int]:
        start = key[1] * self.block_size
        return start, min(start + self.block_size, self.num_rows)

    def next_key(self, key: BlockKey) -> BlockKey | None:
        nxt = (0, key[1] + 1)
        return nxt if nxt[1] * self.block_size < self.num_rows else None

    # -------------------------------------------------------------- blocks
    def cached_block(self, key: BlockKey) -> pa.Table | None:
        with self._lock:
            tbl = self._cache.get(key)
            if tbl is not None:
                self._cache.move_to_end(key)
            return tbl

    def get_block(self, key: BlockKey) -> pa.Table:
        tbl = self.cached_block(key)
        if tbl is not None:
            return tbl
        with self._io_lock:
            tbl = self.cached_block(key)
            if tbl is not None:
                return tbl
            if self.closed:
                raise RuntimeError("view closed")
            start, stop = self.block_row_range(key)
            if self._cur is None:
                self._cur = self.engine.con.cursor()
            # rowid follows insertion order, which is view order; range scans are cheap
            tbl = _to_arrow(self._cur.sql(f"SELECT * FROM {self.table} WHERE rowid >= {start} AND rowid < {stop} ORDER BY rowid"))
            self.blocks_read += 1
            with self._lock:
                self._cache[key] = tbl
                while len(self._cache) > self.cache_blocks:
                    self._cache.popitem(last=False)
            return tbl

    def file_row(self, row: int) -> int | None:
        """Original file row of view row ``row`` if its block is cached, else None."""
        if not self.has_row_numbers:
            return None
        key, off = self.locate(row)
        tbl = self.cached_block(key)
        if tbl is None:
            return None
        return tbl.column(FILE_ROW)[off].as_py()

    def cell(self, row: int, column: int):
        key, off = self.locate(row)
        return self.get_block(key).column(column)[off].as_py()

    def iter_blocks(self) -> Iterator[tuple[int, pa.Table]]:
        for i in range(0, self.num_rows, self.block_size):
            yield i, self.get_block((0, i // self.block_size))

    @property
    def cache_info(self) -> tuple[int, int]:
        with self._lock:
            return len(self._cache), sum(t.nbytes for t in self._cache.values())

    def close(self) -> None:
        with self._io_lock, self._lock:
            if self.closed:
                return
            self.closed = True
            self._cache.clear()
            if self._cur is not None:
                try:
                    self._cur.close()
                except Exception:  # noqa: BLE001
                    pass
                self._cur = None
        self.engine.drop_table(self.table)
