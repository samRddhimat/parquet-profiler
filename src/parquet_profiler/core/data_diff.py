"""Data diff: compare two files, folders or table versions row by row, matched on key columns.

Both sides are read with DuckDB and joined on the key (``IS NOT DISTINCT FROM``,
so null keys match null keys). Only the differences are kept, in a small on-disk
DuckDB database that spills to disk, so the data never has to fit in memory:

* **added**: keys only in B,
* **removed**: keys only in A,
* **changed**: keys in both where at least one compared column differs, with
  which columns changed and their old and new values.

Columns only on one side are reported but not compared. Each side may be a
Delta Lake or Iceberg table at any version (``as_of``), so two versions of the
same table can be compared.
"""

from __future__ import annotations

import math
import os
import shutil
import tempfile
import threading
from dataclasses import dataclass, field
from typing import Any

from .source import Source, quote_str, resolve

ADDED = "added"
REMOVED = "removed"
CHANGED = "changed"
DEFAULT_LIMIT = 1000


class DiffError(ValueError):
    pass


def _qi(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


@dataclass
class Side:
    url: str
    label: str
    rows: int
    columns: list[str]


@dataclass
class ChangedRow:
    key: dict[str, Any]
    changes: dict[str, tuple[Any, Any]]  # column -> (value in A, value in B)


@dataclass
class DataDiff:
    a: Side
    b: Side
    keys: list[str]
    compared: list[str]
    only_a: list[str]
    only_b: list[str]
    ignored: list[str]
    added: int = 0
    removed: int = 0
    changed: int = 0
    column_changes: dict[str, int] = field(default_factory=dict)  # column -> rows where it changed
    added_rows: list[dict] = field(default_factory=list)  # samples, up to the limit
    removed_rows: list[dict] = field(default_factory=list)
    changed_rows: list[ChangedRow] = field(default_factory=list)
    limit: int = DEFAULT_LIMIT
    tolerance: float = 0.0
    _runner: Any = None  # keeps the differences for export until close()

    @property
    def unchanged(self) -> int:
        return max(0, self.a.rows - self.removed - self.changed)

    @property
    def same(self) -> bool:
        return not (self.added or self.removed or self.changed)

    def summary(self) -> str:
        if self.same:
            extra = ""
            if self.only_a or self.only_b:
                extra = " in the compared columns (but the columns differ, see below)"
            return f"No differences: all {self.a.rows:,} rows match on {', '.join(self.keys)}{extra}."
        return (f"{self.added:,} added, {self.removed:,} removed, {self.changed:,} changed, "
                f"{self.unchanged:,} unchanged (A has {self.a.rows:,} rows, B has {self.b.rows:,}).")

    def export(self, path: str) -> str:
        """Write every difference (not only the samples) to ``path`` (.parquet or .csv)."""
        if self._runner is None:
            raise DiffError("The diff was closed; run it again to export")
        return self._runner.export(self, path)

    def close(self) -> None:
        if self._runner is not None:
            self._runner.close()
            self._runner = None


class DiffRunner:
    """Runs one diff; :meth:`interrupt` cancels it from another thread."""

    def __init__(self, a: Source, b: Source, memory_limit: str = "512MB"):
        import duckdb

        self.a, self.b = a, b
        self.tmpdir = tempfile.mkdtemp(prefix="parquet-profiler-diff-")
        config = {"memory_limit": memory_limit, "temp_directory": os.path.join(self.tmpdir, "spill")}
        if "memory" in a.protocols or "memory" in b.protocols:
            config["threads"] = 1
        self.con = duckdb.connect(os.path.join(self.tmpdir, "diff.duckdb"), config=config)
        seen: dict[str, Source] = {}
        for src in (a, b):
            if src.is_local:
                continue
            proto = src.protocols[0]
            other = seen.get(proto)
            if other is not None and other.fs is not src.fs and other.storage_options != src.storage_options:
                raise DiffError(f"Both sides are on {proto}:// but use different connections; DuckDB can use only "
                                "one per kind of storage. Copy one side locally or use one connection for both.")
            if other is None:
                self.con.register_filesystem(src.fs)
                seen[proto] = src
        self._lock = threading.Lock()
        self._active: set = set()
        self._cancelled = False

    def interrupt(self) -> None:
        self._cancelled = True
        with self._lock:
            curs = list(self._active)
        for c in curs:
            try:
                c.interrupt()
            except Exception:  # noqa: BLE001
                pass

    def close(self) -> None:
        self.interrupt()
        try:
            self.con.close()
        except Exception:  # noqa: BLE001
            pass
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def _q(self, sql: str, fetch: str = "all"):
        if self._cancelled:
            raise DiffError("Cancelled")
        cur = self.con.cursor()
        with self._lock:
            self._active.add(cur)
        try:
            res = cur.execute(sql)
            if fetch == "all":
                return res.fetchall(), [d[0] for d in res.description] if res.description else []
            if fetch == "one":
                return res.fetchone()
            return None
        finally:
            with self._lock:
                self._active.discard(cur)
            cur.close()

    # ------------------------------------------------------------------ run
    def run(self, keys: list[str], columns_a: list[str], columns_b: list[str], ignore: list[str] | None = None,
            limit: int = DEFAULT_LIMIT, tolerance: float = 0.0, labels: tuple[str, str] = ("A", "B")) -> DataDiff:
        keys = [k.strip() for k in keys if k and k.strip()]
        if not keys:
            raise DiffError("Choose at least one key column (the column(s) that identify a row, such as id)")
        for side, cols in (("A", columns_a), ("B", columns_b)):
            missing = [k for k in keys if k not in cols]
            if missing:
                raise DiffError(f"Key column(s) {', '.join(missing)} not in {side}")
        ignore = [c for c in (ignore or []) if c]
        set_b = set(columns_b)
        common = [c for c in columns_a if c in set_b and c not in keys]
        compared = [c for c in common if c not in ignore]
        only_a = [c for c in columns_a if c not in set_b]
        only_b = [c for c in columns_b if c not in set(columns_a)]

        for name, src in (("a", self.a), ("b", self.b)):
            cols = ", ".join(_qi(c) for c in keys + compared)
            self._q(f"CREATE VIEW {name} AS SELECT {cols}, true AS __pp_in FROM {src.scan_sql()}", fetch=None)
        self._check_unique(keys, labels)
        n_a = self._q("SELECT count(*) FROM a", "one")[0]
        n_b = self._q("SELECT count(*) FROM b", "one")[0]

        types = {}
        for name in ("a", "b"):
            rows, _ = self._q(f"DESCRIBE {name}")
            types[name] = {r[0]: r[1] for r in rows}
        diffs = {c: self._distinct_sql(c, types["a"][c], types["b"][c], tolerance) for c in compared}
        on = " AND ".join(f"a.{_qi(k)} IS NOT DISTINCT FROM b.{_qi(k)}" for k in keys)
        key_sel = ", ".join(f"COALESCE(a.{_qi(k)}, b.{_qi(k)}) AS {_qi(k)}" for k in keys)
        flags = "".join(f", ({d}) AS {_qi('__pp_d_' + c)}" for c, d in diffs.items())
        vals = "".join(f", a.{_qi(c)} AS {_qi(c + '__a')}, b.{_qi(c)} AS {_qi(c + '__b')}" for c in compared)
        any_diff = " OR ".join(f"({d})" for d in diffs.values()) or "false"
        change = ("CASE WHEN b.__pp_in IS NULL THEN 'removed' WHEN a.__pp_in IS NULL THEN 'added' "
                  "ELSE 'changed' END")
        self._q(f"CREATE TABLE d AS SELECT {change} AS __pp_change, {key_sel}{flags}{vals} "
                f"FROM a FULL OUTER JOIN b ON {on} "
                f"WHERE a.__pp_in IS NULL OR b.__pp_in IS NULL OR {any_diff}", fetch=None)

        counts = ", ".join([f"count_if(__pp_change = '{x}')" for x in (ADDED, REMOVED, CHANGED)] +
                           [f"count_if(__pp_change = 'changed' AND {_qi('__pp_d_' + c)})" for c in compared])
        row = self._q(f"SELECT {counts} FROM d", "one")
        result = DataDiff(Side(self.a.url, labels[0], n_a, list(columns_a)), Side(self.b.url, labels[1], n_b,
                                                                                 list(columns_b)),
                          keys, compared, only_a, only_b, [c for c in ignore if c in common], limit=limit,
                          tolerance=tolerance)
        result.added, result.removed, result.changed = (int(v or 0) for v in row[:3])
        result.column_changes = {c: int(v or 0) for c, v in zip(compared, row[3:]) if v}
        result.column_changes = dict(sorted(result.column_changes.items(), key=lambda kv: -kv[1]))
        order = ", ".join(_qi(k) for k in keys)
        if limit > 0:
            for kind, side in ((ADDED, "b"), (REMOVED, "a")):
                cols = [_qi(k) for k in keys] + [_qi(f"{c}__{side}") + f" AS {_qi(c)}" for c in compared]
                rows, names = self._q(f"SELECT {', '.join(cols)} FROM d WHERE __pp_change = '{kind}' "
                                      f"ORDER BY {order} LIMIT {int(limit)}")
                target = result.added_rows if kind == ADDED else result.removed_rows
                target.extend(dict(zip(names, r)) for r in rows)
            rows, names = self._q(f"SELECT * FROM d WHERE __pp_change = 'changed' ORDER BY {order} LIMIT {int(limit)}")
            for r in rows:
                rec = dict(zip(names, r))
                changes = {c: (rec[c + "__a"], rec[c + "__b"]) for c in compared if rec["__pp_d_" + c]}
                result.changed_rows.append(ChangedRow({k: rec[k] for k in keys}, changes))
        result._runner = self
        return result

    def _check_unique(self, keys: list[str], labels) -> None:
        k = ", ".join(_qi(c) for c in keys)
        for name, label in (("a", f"A ({labels[0]})"), ("b", f"B ({labels[1]})")):
            row = self._q(f"SELECT count(*), min(n), any_value(ex) FROM (SELECT count(*) AS n, "
                          f"CAST(row({k}) AS VARCHAR) AS ex FROM {name} GROUP BY {k} HAVING count(*) > 1)", "one")
            if row and row[0]:
                raise DiffError(f"The key ({', '.join(keys)}) is not unique in {label}: {row[0]:,} key value(s) "
                                f"repeat, e.g. {row[2]}. Add more key columns so each row is identified once.")

    def _distinct_sql(self, c: str, ta: str, tb: str, tolerance: float) -> str:
        a, b = f"a.{_qi(c)}", f"b.{_qi(c)}"
        floats = ("FLOAT", "DOUBLE", "REAL")
        if tolerance > 0 and (ta.upper() in floats or tb.upper() in floats or ta.upper().startswith("DECIMAL")):
            return (f"CASE WHEN {a} IS NULL OR {b} IS NULL THEN {a} IS DISTINCT FROM {b} "
                    f"ELSE abs(CAST({a} AS DOUBLE) - CAST({b} AS DOUBLE)) > {float(tolerance)!r} END")
        expr = f"{a} IS DISTINCT FROM {b}"
        if ta == tb or (_family(ta) == _family(tb) and _family(ta) in ("number", "time", "text")):
            return expr
        # e.g. a number that became text: compare what they look like, never cast (which could fail)
        return f"CAST({a} AS VARCHAR) IS DISTINCT FROM CAST({b} AS VARCHAR)"

    def export(self, diff: DataDiff, path: str) -> str:
        path = path.replace("\\", "/")
        if "://" not in path:
            path = os.path.abspath(path).replace("\\", "/")
            os.makedirs(os.path.dirname(path), exist_ok=True)
        fmt = "csv" if path.lower().endswith(".csv") else "parquet"
        cols = ["__pp_change AS change"] + [_qi(k) for k in diff.keys]
        for c in diff.compared:
            cols += [_qi(c + "__a"), _qi(c + "__b")]
        order = ", ".join(_qi(k) for k in diff.keys)
        opts = "FORMAT csv, HEADER true" if fmt == "csv" else "FORMAT parquet, COMPRESSION zstd"
        self._q(f"COPY (SELECT {', '.join(cols)} FROM d ORDER BY change, {order}) TO {quote_str(path)} ({opts})",
                fetch=None)
        return path


_NUMBER = ("TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT", "UTINYINT", "USMALLINT", "UINTEGER",
           "UBIGINT", "UHUGEINT", "FLOAT", "DOUBLE", "REAL", "DECIMAL")


def _family(t: str) -> str:
    t = t.upper()
    if t.startswith(_NUMBER):
        return "number"
    if t.startswith(("TIMESTAMP", "DATE")):
        return "time"
    if t in ("VARCHAR", "STRING", "TEXT"):
        return "text"
    return t


def _columns(src: Source) -> list[str]:
    from .reader import ParquetReader

    with ParquetReader(src, cache_blocks=1) as r:
        return list(r.all_columns)


def side_label(url: str, src: Source) -> str:
    t = src.table
    name = url.rstrip("/").replace("\\", "/").rsplit("/", 1)[-1] or url
    return f"{name} ({t.label})" if t is not None else name


def run_diff(a_url: str, b_url: str, keys: list[str], opts_a: dict | None = None, opts_b: dict | None = None,
             as_of_a=None, as_of_b=None, ignore: list[str] | None = None, limit: int = DEFAULT_LIMIT,
             tolerance: float = 0.0, memory_limit: str = "512MB", on_runner=None) -> DataDiff:
    """Resolve both sides and diff them. Call ``close()`` on the result when done (it holds a temp database).

    ``on_runner(runner)`` is called once the DuckDB runner exists, so a caller can ``interrupt()`` it.
    """
    a = resolve(a_url, opts_a or {}, as_of=as_of_a)
    b = resolve(b_url, opts_b if opts_b is not None else (opts_a or {}), as_of=as_of_b)
    la, lb = side_label(a_url, a), side_label(b_url, b)
    if la == lb:
        la, lb = f"A: {la}", f"B: {lb}"
    runner = DiffRunner(a, b, memory_limit)
    if on_runner is not None:
        on_runner(runner)
    try:
        return runner.run(keys, _columns(a), _columns(b), ignore, limit, tolerance, (la, lb))
    except BaseException:
        runner.close()
        raise


def guess_keys(columns_a: list[str], columns_b: list[str]) -> list[str]:
    """A likely key: ``id``, then ``<something>_id`` / ``key`` columns both sides have."""
    common = [c for c in columns_a if c in set(columns_b)]
    lower = {c.lower(): c for c in common}
    for name in ("id", "key", "uuid", "pk"):
        if name in lower:
            return [lower[name]]
    ids = [c for c in common if c.lower().endswith(("_id", "_key", "id")) and not c.lower().endswith("valid")]
    return ids[:1]


def _fmt(v) -> str:
    if v is None:
        return "null"
    if isinstance(v, float) and not math.isfinite(v):
        return str(v)
    s = str(v)
    return s if len(s) <= 60 else s[:57] + "…"


def format_text(diff: DataDiff, limit: int = 20) -> str:
    lines = [f"A: {diff.a.label}   ({diff.a.url})", f"B: {diff.b.label}   ({diff.b.url})",
             f"Key: {', '.join(diff.keys)}", "", diff.summary()]
    if diff.only_a:
        lines.append(f"Columns only in A (not compared): {', '.join(diff.only_a)}")
    if diff.only_b:
        lines.append(f"Columns only in B (not compared): {', '.join(diff.only_b)}")
    if diff.ignored:
        lines.append(f"Ignored: {', '.join(diff.ignored)}")
    if diff.tolerance:
        lines.append(f"Numbers within {diff.tolerance:g} count as equal.")
    if diff.column_changes:
        lines += ["", "Changed columns:"]
        lines += [f"  {c}: {n:,} row(s)" for c, n in diff.column_changes.items()]

    def key_text(k: dict) -> str:
        return ", ".join(f"{n}={_fmt(v)}" for n, v in k.items())

    if diff.changed_rows:
        lines += ["", f"Changed rows (first {min(limit, len(diff.changed_rows))} of {diff.changed:,}):"]
        for row in diff.changed_rows[:limit]:
            parts = "; ".join(f"{c}: {_fmt(a)} -> {_fmt(b)}" for c, (a, b) in row.changes.items())
            lines.append(f"  {key_text(row.key)}  |  {parts}")
    for title, rows, total in (("Added rows", diff.added_rows, diff.added),
                               ("Removed rows", diff.removed_rows, diff.removed)):
        if rows:
            lines += ["", f"{title} (first {min(limit, len(rows))} of {total:,}):"]
            for r in rows[:limit]:
                lines.append("  " + ", ".join(f"{n}={_fmt(v)}" for n, v in r.items()))
    return "\n".join(lines)
