"""Resolve a user-supplied path or URL to an fsspec filesystem.

Supported out of the box: local paths and ``file://``. With the optional extras
installed: ``s3://`` (s3fs, also MinIO and other S3-compatible stores),
``gs://``/``gcs://`` (gcsfs), ``abfs://``/``az://`` (adlfs), ``http(s)://``
(aiohttp) and anything else fsspec knows about.

A path can be a single Parquet file, a folder (for example a Spark or Hive
style table such as ``sales/year=2024/month=01/part-0.parquet``) or a glob
(``s3://bucket/sales/*/*.parquet``). Folders and globs are opened as one
*dataset*: every Parquet file inside is read in turn, and ``key=value`` folder
names become extra columns (hive partitioning).
"""

from __future__ import annotations

import functools
import os
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any
from urllib.parse import unquote

from fsspec.core import url_to_fs

LOCAL_PROTOCOLS = {"file", "local"}
PARQUET_EXTENSIONS = (".parquet", ".parq", ".pq")
HIVE_NULL = "__HIVE_DEFAULT_PARTITION__"
GLOB_CHARS = re.compile(r"[*?\[]")
_INT = re.compile(r"^-?\d{1,18}$")


MTIME_KEYS = ("mtime", "LastModified", "last_modified", "updated", "mtime_ns", "created", "creation_time")


def file_mtime(info: dict) -> datetime | None:
    """Last-modified time from an fsspec ``info`` dict (local, S3/MinIO, GCS, Azure, memory), in UTC."""
    for key in MTIME_KEYS:
        v = info.get(key)
        if v is None:
            continue
        try:
            if isinstance(v, datetime):
                return v if v.tzinfo else v.replace(tzinfo=timezone.utc)
            if isinstance(v, (int, float)):
                return datetime.fromtimestamp(v / 1e9 if key == "mtime_ns" else v, tz=timezone.utc)
            if isinstance(v, str):
                d = datetime.fromisoformat(v.replace("Z", "+00:00"))
                return d if d.tzinfo else d.replace(tzinfo=timezone.utc)
        except (ValueError, OverflowError, OSError):
            continue
    return None


def _natural_key(s: str):
    return [int(t) if t.isdigit() else t for t in re.split(r"(\d+)", s)]


def quote_str(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


@functools.lru_cache(maxsize=1)
def hive_null_supported() -> bool:
    """DuckDB 2.0+ reads ``__HIVE_DEFAULT_PARTITION__`` as NULL; older versions keep the text."""
    try:
        import duckdb

        return int(duckdb.__version__.split(".")[0]) >= 2
    except Exception:  # noqa: BLE001
        return True


def hive_pairs(path: str) -> list[tuple[str, str | None]]:
    """``key=value`` folder names in ``path`` (as DuckDB reads them), outermost first.

    ``__HIVE_DEFAULT_PARTITION__`` (Spark's folder for null keys) gives ``None``, or
    the text itself with DuckDB before 2.0, so the table and filters always agree.
    """
    out = []
    for seg in path.replace("\\", "/").split("/")[:-1]:
        if "=" in seg and not seg.startswith("="):
            k, v = seg.split("=", 1)
            v = unquote(v)
            out.append((unquote(k), None if v == HIVE_NULL and hive_null_supported() else v))
    return out


def infer_partitions(paths: list[str]) -> dict[str, str]:
    """Partition columns shared by every file, with a DuckDB type (BIGINT or VARCHAR).

    Returns ``{}`` when the files disagree on the partition keys, as DuckDB would
    refuse such a mix.
    """
    if not paths:
        return {}
    keys = None
    values: dict[str, list[str | None]] = {}
    for p in paths:
        pairs = hive_pairs(p)
        names = [k for k, _ in pairs]
        if len(set(names)) != len(names):
            return {}
        if keys is None:
            keys = names
        elif names != keys:
            return {}
        for k, v in pairs:
            values.setdefault(k, []).append(v)
    out = {}
    for k in keys or []:
        vals = [v for v in values[k] if v is not None]
        out[k] = "BIGINT" if vals and all(_INT.match(v) for v in vals) else "VARCHAR"
    return out


@dataclass
class Source:
    """A Parquet location: the fsspec filesystem plus the path (or files) inside it.

    For a dataset, ``files`` lists every Parquet file (fs paths, sorted) and
    ``partitions`` maps each hive partition column to its DuckDB type.
    ``file_offsets`` (first global row of each file) is filled in by the reader
    once it has read the footers.
    """

    url: str
    fs: Any
    fs_path: str
    storage_options: dict = field(default_factory=dict)
    files: list[str] | None = None
    partitions: dict[str, str] = field(default_factory=dict)
    file_sizes: list[int | None] | None = None
    file_offsets: list[int] | None = None
    file_mtimes: list[datetime | None] | None = None
    # explicit partition values per file (Delta Lake: from the log, not the folder names)
    file_partitions: list[dict[str, str | None]] | None = None
    table: Any = None  # tables.TableSnapshot for a Delta Lake or Iceberg table
    connection: str | None = None  # name of the saved connection used, if any
    # deleted row positions per file (Delta deletion vectors, Iceberg delete files), or None
    file_deletes: list | None = None
    _sidecar: str | None = field(default=None, repr=False)

    # ---------------------------------------------------------------- deletes
    @property
    def has_deletes(self) -> bool:
        return bool(self.file_deletes) and any(self.file_deletes)

    @property
    def deleted_rows(self) -> int:
        return sum(len(d) for d in self.file_deletes or [] if d)

    def deleted_positions(self, path: str):
        """Sorted deleted row positions of file ``path`` (an ``array('q')``), or None."""
        if not self.has_deletes:
            return None
        if not hasattr(self, "_del_index"):
            self._del_index = dict(zip(self.paths, self.file_deletes))
        return self._del_index.get(path) or None

    @property
    def deletes_sidecar(self) -> str:
        """Local Parquet file of ``(filename, pos, before)`` that DuckDB anti-joins on (written once)."""
        if self._sidecar is None:
            from .deletes import write_sidecar

            self._sidecar = write_sidecar([(self.file_url(p), d) for p, d in zip(self.paths, self.file_deletes) if d])
        return self._sidecar

    @property
    def protocols(self) -> tuple[str, ...]:
        proto = self.fs.protocol
        return tuple(proto) if isinstance(proto, (tuple, list)) else (proto,)

    @property
    def is_local(self) -> bool:
        return bool(LOCAL_PROTOCOLS.intersection(self.protocols))

    @property
    def is_dataset(self) -> bool:
        return self.files is not None

    @property
    def paths(self) -> list[str]:
        """Every Parquet file of this source (one for a plain file)."""
        return list(self.files) if self.files is not None else [self.fs_path]

    @property
    def display_name(self) -> str:
        if self.table is not None:
            return self.table.root.rstrip("/").rsplit("/", 1)[-1] or self.url
        path = GLOB_CHARS.split(self.fs_path)[0] if self.is_dataset else self.fs_path
        return path.rstrip("/").rsplit("/", 1)[-1] or self.url

    def file_url(self, path: str) -> str:
        """Path with protocol, as DuckDB's fsspec bridge expects it."""
        if self.is_local:
            return path
        return self.fs.unstrip_protocol(path)

    @property
    def full_url(self) -> str:
        return self.file_url(self.fs_path)

    # ------------------------------------------------------------------ DuckDB
    def scan_sql(self, row_numbers: bool = False) -> str:
        """``read_parquet(...)`` over this file or dataset (deleted rows of a table left out)."""
        if self.has_deletes:
            return self._deletes_scan(row_numbers)
        if not self.is_dataset:
            target = quote_str(self.full_url)
        else:
            target = "[" + ", ".join(quote_str(self.file_url(p)) for p in self.paths) + "]"
        if self.is_dataset and self.partitions and self.file_partitions is not None:
            return self._joined_scan(target, row_numbers)
        extra = ""
        if self.is_dataset:
            extra += ", union_by_name=true"
            if self.partitions:
                types = ", ".join(f"{quote_str(k)}: {t}" for k, t in self.partitions.items())
                extra += f", hive_partitioning=true, hive_types={{{types}}}"
            else:
                extra += ", hive_partitioning=false"
        if row_numbers:
            extra += ", file_row_number=true"
        return f"read_parquet({target}{extra})"

    def _deletes_scan(self, row_numbers: bool) -> str:
        """The table's files without deleted rows: an anti join on ``(filename, file_row_number)``.

        With ``row_numbers`` the ``file_row_number`` column counts live rows only
        (a row's position minus the deleted rows before it in its file), so it
        matches the row numbers of the table view.
        """
        target = "[" + ", ".join(quote_str(self.file_url(p)) for p in self.paths) + "]"
        side = f"read_parquet({quote_str(self.deletes_sidecar)})"
        extra = ", union_by_name=true, hive_partitioning=false" + (", file_row_number=true" if row_numbers else "")
        cols = "t.*"
        tail = ""
        if row_numbers:
            cols = ("t.* REPLACE (t.file_row_number - COALESCE(__pp_d2.\"before\" + 1, 0) AS file_row_number)")
            tail = (f" ASOF LEFT JOIN {side} AS __pp_d2 ON t.filename = __pp_d2.filename "
                    "AND t.file_row_number > __pp_d2.pos")
        base = (f"(SELECT {cols}, t.filename AS filename FROM read_parquet({target}{extra}) AS t "
                f"ANTI JOIN {side} AS __pp_d ON t.filename = __pp_d.filename AND t.file_row_number = __pp_d.pos"
                f"{tail})")
        if self.partitions and self.file_partitions is not None:
            return self._joined_scan(target, row_numbers, base)
        return base

    def _joined_scan(self, target: str, row_numbers: bool, base: str | None = None) -> str:
        """Files plus partition values from a table log, joined on DuckDB's ``filename`` column."""
        keys = list(self.partitions)
        extra = ", union_by_name=true, hive_partitioning=false" + (", file_row_number=true" if row_numbers else "")
        rows = []
        for p, vals in zip(self.paths, self.file_partitions):
            cells = [quote_str(self.file_url(p))]
            cells += ["NULL" if vals.get(k) is None else quote_str(str(vals[k])) for k in keys]
            rows.append("(" + ", ".join(cells) + ")")
        names = ", ".join(['"__pp_file"'] + [_qi(k) for k in keys])
        cols = ", ".join(f"TRY_CAST(p.{_qi(k)} AS {t}) AS {_qi(k)}" for k, t in self.partitions.items())
        if base is not None:  # already has a filename column
            return (f"(SELECT t.*, {cols} FROM {base} AS t "
                    f"LEFT JOIN (VALUES {', '.join(rows)}) AS p({names}) ON t.filename = p.\"__pp_file\")")
        return (f"(SELECT t.*, t.filename AS filename, {cols} FROM read_parquet({target}{extra}) AS t "
                f"LEFT JOIN (VALUES {', '.join(rows)}) AS p({names}) ON t.filename = p.\"__pp_file\")")

    @property
    def row_number_sql(self) -> str:
        """SQL for a row's position in the whole file or dataset (needs ``row_numbers=True``).

        For a dataset this adds the file's first row, looked up by DuckDB's
        ``filename`` column (``file_index`` can't be used: it counts only the
        files left after partition pruning).
        """
        if not self.is_dataset or not self.file_offsets or len(self.file_offsets) <= 1:
            return "file_row_number"
        pairs = ", ".join(f"{quote_str(self.file_url(p))}: {o}" for p, o in zip(self.paths, self.file_offsets))
        return f"(file_row_number + map_extract(MAP {{{pairs}}}::MAP(VARCHAR, BIGINT), filename)[1])"

    # -------------------------------------------------------------------- I/O
    def open_file(self, path: str):
        # Large block size + "readahead" cache keeps remote range requests few and small.
        kwargs = {} if self.is_local else {"block_size": 4 * 1024 * 1024, "cache_type": "readahead"}
        return self.fs.open(path, "rb", **kwargs)

    def open(self):
        return self.open_file(self.paths[0])

    def size(self) -> int | None:
        if self.is_dataset:
            if self.file_sizes and all(s is not None for s in self.file_sizes):
                return int(sum(self.file_sizes))
            return None
        try:
            return int(self.fs.size(self.fs_path))
        except Exception:  # noqa: BLE001 - size is informational only
            return None

    def partition_values(self, path: str) -> dict[str, str | None]:
        if not self.partitions:
            return {}
        if self.file_partitions is not None:
            if not hasattr(self, "_pv_index"):
                self._pv_index = dict(zip(self.paths, self.file_partitions))
            vals = self._pv_index.get(path, {})
            return {k: vals.get(k) for k in self.partitions}
        return {k: v for k, v in hive_pairs(path) if k in self.partitions}

    def partition_labels(self, index: int) -> dict[str, str]:
        """Partition of file ``index`` for the partition view: table partitions, hive folders or the folder."""
        if self.table is not None:
            return dict(self.table.files[index].labels)
        path = self.paths[index]
        pairs = hive_pairs(path)
        if pairs:
            return {k: "null" if v is None else v for k, v in pairs}
        base = GLOB_CHARS.split(self.fs_path)[0].rstrip("/") if self.is_dataset else ""
        folder = path.rsplit("/", 1)[0]
        rel = folder[len(base):].strip("/") if folder.startswith(base) else folder
        return {"folder": rel or "."}


def _hidden(rel: str) -> bool:
    return any(seg.startswith((".", "_")) for seg in rel.split("/") if seg)


def list_dataset_info(fs, root: str, pattern: str | None = None) -> list[tuple[str, dict]]:
    """``(path, fsspec info)`` of the Parquet files under ``root`` or matching ``pattern``, in name order."""
    if pattern:
        found = fs.glob(pattern, detail=True)
        base = GLOB_CHARS.split(pattern)[0].rsplit("/", 1)[0]
    else:
        found = fs.find(root, detail=True)
        base = root.rstrip("/")
    files = []
    for path, info in found.items():
        if info.get("type", "file") != "file":
            continue
        rel = path[len(base):] if path.startswith(base) else path.rsplit("/", 1)[-1]
        if _hidden(rel) or not path.lower().endswith(PARQUET_EXTENSIONS):
            continue
        files.append((path, info))
    files.sort(key=lambda t: _natural_key(t[0]))
    return files


def list_dataset(fs, root: str, pattern: str | None = None) -> tuple[list[str], list[int | None]]:
    """Parquet files under ``root`` (or matching glob ``pattern``), skipping ``_SUCCESS``, ``.crc`` and the like."""
    files = list_dataset_info(fs, root, pattern)
    return [p for p, _ in files], [i.get("size") for _, i in files]


def _qi(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def resolve(url: str, storage_options: dict | None = None, connection: str | None = None,
            as_of=None) -> Source:
    """Turn ``url`` (local path, s3://..., gs://..., https://..., a folder, a glob, or a Delta Lake /
    Iceberg table) into a :class:`Source`. ``as_of`` picks a table version, snapshot id or time."""
    url = url.strip()
    if "://" not in url:
        url = os.path.abspath(os.path.expanduser(url))
    opts = dict(storage_options or {})
    if url.lower().startswith(("s3://", "s3a://")):
        from .connections import check_s3fs

        check_s3fs()  # a clear message instead of botocore's "unexpected keyword argument"
    fs, fs_path = url_to_fs(url, **opts)
    src = Source(url=url, fs=fs, fs_path=fs_path, storage_options=opts, connection=connection)
    is_glob = bool(GLOB_CHARS.search(fs_path))
    from . import tables

    found_table = None if is_glob else tables.detect(fs, fs_path)
    if found_table:
        fmt, root = found_table
        meta_file = fs_path if fs_path.endswith(".metadata.json") else None
        snap = tables.load(fs, fmt, root, tables.parse_as_of(as_of), meta_file)
        if not snap.files:
            raise FileNotFoundError(f"{tables.FORMAT_NAMES[fmt]} table {url} has no data files in {snap.label}")
        src.table = snap
        src.files = [f.path for f in snap.files]
        src.file_sizes = [f.size for f in snap.files]
        src.file_mtimes = [f.mtime for f in snap.files]
        if snap.partition_columns:
            src.partitions = dict(snap.partition_columns)
            src.file_partitions = [f.partition for f in snap.files]
        if any(f.deleted for f in snap.files):
            src.file_deletes = [f.deleted for f in snap.files]
        return src
    if as_of not in (None, ""):
        raise ValueError(f"{url} is not a Delta Lake or Iceberg table, so it has no versions to choose from")
    if is_glob or _isdir(fs, fs_path):
        found = list_dataset_info(fs, fs_path, fs_path if is_glob else None)
        if not found:
            raise FileNotFoundError(f"No Parquet files ({', '.join(PARQUET_EXTENSIONS)}) found in {url}")
        files = [p for p, _ in found]
        src.files = files
        src.file_sizes = [i.get("size") for _, i in found]
        src.file_mtimes = [file_mtime(i) for _, i in found]
        src.partitions = infer_partitions(files)
    return src


def _isdir(fs, path: str) -> bool:
    try:
        return bool(fs.isdir(path))
    except Exception:  # noqa: BLE001 - e.g. http has no folders
        return False
