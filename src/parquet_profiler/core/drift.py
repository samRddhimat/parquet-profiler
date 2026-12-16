"""Schema drift across the files of a folder or glob, from footers only (no data is read).

Files are put in order (by path, or by last-modified time) and each file's schema
is compared with the file before it. Every change is pinned to the file that
introduced it and labelled:

* **safe evolution**: a new nullable column, a widened type (``int32`` to
  ``int64``, ``float`` to ``double``), a column that now allows nulls;
* **breaking drift**: a dropped column, a narrowed or incompatible type, a
  column that no longer allows nulls, a new required (NOT NULL) column, or a
  likely rename (one column dropped and another of the same type added in the
  same file).

A change that is later undone shows up twice: once where it appears and once
where it goes away, so a single odd file in the middle stands out.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime

import pyarrow as pa
import pyarrow.parquet as pq

from .schema_diff import NULLABILITY, ONLY_A, ONLY_B, TYPE_CHANGED, compare_schemas
from .source import Source, resolve

SAFE = "safe"
BREAKING = "breaking"

ORDER_PATH = "path"
ORDER_MTIME = "mtime"


@dataclass
class FileSchema:
    path: str
    schema: pa.Schema
    rows: int = 0
    mtime: datetime | None = None
    version: int = 0  # schema version number (1 = the first file's schema)


@dataclass
class Change:
    file_index: int  # position in the ordered file list
    path: str  # file that introduced the change
    mtime: datetime | None
    column: str
    kind: str  # "column added", "type widened", ...
    verdict: str  # SAFE or BREAKING
    before: str = ""
    after: str = ""
    detail: str = ""
    previous_path: str = ""

    @property
    def breaking(self) -> bool:
        return self.verdict == BREAKING


@dataclass
class DriftReport:
    root: str
    order: str
    files: list[FileSchema]
    changes: list[Change] = field(default_factory=list)
    versions: list[tuple[pa.Schema, list[int]]] = field(default_factory=list)  # schema -> file indexes

    @property
    def num_versions(self) -> int:
        return len(self.versions)

    @property
    def breaking(self) -> list[Change]:
        return [c for c in self.changes if c.breaking]

    @property
    def safe(self) -> list[Change]:
        return [c for c in self.changes if not c.breaking]

    @property
    def consistent(self) -> bool:
        return self.num_versions <= 1

    def summary(self) -> str:
        n = len(self.files)
        if not n:
            return "No Parquet files."
        if self.consistent:
            return f"All {n:,} files have the same schema."
        return (f"{n:,} files, {self.num_versions} schema versions: "
                f"{len(self.breaking)} breaking change(s), {len(self.safe)} safe change(s).")


def _classify(row) -> tuple[str, str, str] | None:
    """(kind, verdict, detail) for one schema_diff row, or None when nothing changed."""
    if row.status == ONLY_B:
        if row.nullable_b is False:
            return "required column added", BREAKING, "NOT NULL column: older files have no values for it"
        return "column added", SAFE, "older files read it as null"
    if row.status == ONLY_A:
        return "column dropped", BREAKING, "readers expecting it get nulls or fail"
    if row.status == TYPE_CHANGED:
        if row.note.startswith("B widens A"):
            return "type widened", SAFE, "older values fit the new type"
        if row.note.startswith("A widens B"):
            return "type narrowed", BREAKING, "values may not fit the new type"
        return "type changed", BREAKING, "incompatible types: a cast is needed"
    if row.status == NULLABILITY:
        if row.nullable_b:
            return "now nullable", SAFE, "the column may now hold nulls"
        return "now NOT NULL", BREAKING, "older files may hold nulls"
    return None


def _diff(prev: pa.Schema, cur: pa.Schema) -> list[tuple[str, str, str, str, str, str]]:
    """Changes from ``prev`` to ``cur``: (column, kind, verdict, before, after, detail)."""
    rows = compare_schemas(prev, cur, ignore_order=True)
    added_parents = {r.path for r in rows if r.status == ONLY_B}
    dropped_parents = {r.path for r in rows if r.status == ONLY_A}

    def under(path, parents):
        return any(path.startswith(p + ".") for p in parents)

    out = []
    dropped, added = [], []
    for r in rows:
        # a whole new/removed struct is one change, not one per member
        if r.status == ONLY_B and under(r.path, added_parents):
            continue
        if r.status == ONLY_A and under(r.path, dropped_parents):
            continue
        c = _classify(r)
        if c is None:
            continue
        kind, verdict, detail = c
        item = [r.path, kind, verdict, r.type_a, r.type_b, detail]
        if r.status == ONLY_A:
            dropped.append(item)
        elif r.status == ONLY_B:
            added.append(item)
        out.append(item)
    # one column gone and one of the same type (and parent) new in the same file: probably a rename
    used: set[int] = set()
    for d in dropped:
        parent = d[0].rpartition(".")[0]
        for ai, a in enumerate(added):
            if ai in used or a[0].rpartition(".")[0] != parent or a[4] != d[3]:
                continue
            used.add(ai)
            out.remove(d)
            out.remove(a)
            out.append([d[0], "possible rename", BREAKING, d[0], a[0],
                        f"'{d[0]}' gone and '{a[0]}' ({a[4]}) new in the same file"])
            break
    return [tuple(x) for x in out]


def analyze(files: list[FileSchema], root: str = "", order: str = ORDER_PATH) -> DriftReport:
    """Order ``files`` and find every schema change between neighbours."""
    if order == ORDER_MTIME:
        far = datetime.max.replace(tzinfo=None)
        files = sorted(files, key=lambda f: ((f.mtime.replace(tzinfo=None) if f.mtime else far), f.path))
    report = DriftReport(root, order, list(files))
    for i, f in enumerate(report.files):
        sch = f.schema.remove_metadata()
        for vi, (vs, idx) in enumerate(report.versions):
            if vs.equals(sch):
                idx.append(i)
                f.version = vi + 1
                break
        else:
            report.versions.append((sch, [i]))
            f.version = len(report.versions)
        if i == 0:
            continue
        prev = report.files[i - 1]
        if prev.version == f.version:
            continue
        for col, kind, verdict, before, after, detail in _diff(prev.schema.remove_metadata(), sch):
            report.changes.append(Change(i, f.path, f.mtime, col, kind, verdict, before, after, detail, prev.path))
    return report


def _footer(source: Source, path: str) -> tuple[pa.Schema, int]:
    with source.open_file(path) as fh:
        try:
            md = pq.ParquetFile(fh).metadata
        except Exception as exc:  # noqa: BLE001
            raise ValueError(f"{path}: {exc}") from exc
    return md.schema.to_arrow_schema(), md.num_rows


def scan(url: str, storage_options: dict | None = None, order: str = ORDER_PATH,
         threads: int = 16, as_of=None) -> DriftReport:
    """Read the footer of every Parquet file in folder/glob/table ``url`` and report the drift."""
    source = resolve(url, storage_options, as_of=as_of)
    if not source.is_dataset:
        raise ValueError(f"{url} is a single file. Give a folder or a glob to check schema drift.")
    paths = source.paths
    with ThreadPoolExecutor(max_workers=max(1, min(threads, len(paths)))) as ex:
        footers = list(ex.map(lambda p: _footer(source, p), paths))
    mtimes = source.file_mtimes or [None] * len(paths)
    files = [FileSchema(p, s, n, m) for p, (s, n), m in zip(paths, footers, mtimes)]
    return analyze(files, url, order)


def from_reader(reader, order: str = ORDER_PATH) -> DriftReport:
    """Drift of an open folder, from the footers the reader already holds."""
    src = reader.source
    mtimes = src.file_mtimes or [None] * len(reader.parts)
    files = [FileSchema(p.path, p.arrow_schema, p.metadata.num_rows, m) for p, m in zip(reader.parts, mtimes)]
    return analyze(files, src.url, order)


def format_text(report: DriftReport, only_breaking: bool = False) -> str:
    """Plain-text report for the command line and the clipboard."""
    lines = [f"Schema drift: {report.root}", f"Order: by {'modified time' if report.order == ORDER_MTIME else 'path'}",
             report.summary(), ""]
    changes = report.breaking if only_breaking else report.changes
    if changes:
        lines.append("Changes (file that introduced them):")
        for c in changes:
            when = f" [{c.mtime:%Y-%m-%d %H:%M}]" if c.mtime else ""
            arrow = f" {c.before or '-'} -> {c.after or '-'}"
            lines.append(f"  {c.verdict.upper():8} {c.kind:22} {c.column:24}{arrow}")
            lines.append(f"           in {c.path}{when}")
            if c.detail:
                lines.append(f"           {c.detail}")
        lines.append("")
    if report.num_versions > 1:
        lines.append("Schema versions:")
        for vi, (sch, idx) in enumerate(report.versions, 1):
            first = report.files[idx[0]].path
            lines.append(f"  v{vi}: {len(idx):,} file(s), {len(sch)} columns, first seen in {first}")
    return "\n".join(lines).rstrip()
