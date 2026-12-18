"""Browse buckets and folders of an object store (S3, MinIO, GCS, Azure) or any fsspec filesystem.

Used by the bucket browser in the Open dialog and by ``parquet-profiler --ls``.
Listing a folder is one ``ls`` request (object stores list one "folder" level
with a delimiter, so even a huge bucket answers quickly). Whether a sub-folder
is a Delta Lake or Iceberg table takes one more small request per folder, so it
is checked separately (:func:`probe_tables`) and only for the folders shown.
"""

from __future__ import annotations

import posixpath
import re
from dataclasses import dataclass, field
from datetime import datetime

from .source import PARQUET_EXTENSIONS, file_mtime

BUCKET = "bucket"
FOLDER = "folder"
PARQUET = "parquet"
FILE = "file"
DELTA_TABLE = "delta"
ICEBERG_TABLE = "iceberg"

KIND_LABELS = {BUCKET: "Bucket", FOLDER: "Folder", PARQUET: "Parquet file", FILE: "File",
               DELTA_TABLE: "Delta Lake table", ICEBERG_TABLE: "Iceberg table"}
ROOT_NAMES = {"s3": "buckets", "s3a": "buckets", "gs": "buckets", "gcs": "buckets", "abfs": "containers",
              "abfss": "containers", "az": "containers"}
MAX_PROBES = 200  # sub-folders checked for tables per listing


@dataclass
class Entry:
    name: str
    path: str  # fs path (no protocol)
    kind: str
    size: int | None = None
    mtime: datetime | None = None

    @property
    def is_folder(self) -> bool:
        return self.kind in (BUCKET, FOLDER, DELTA_TABLE, ICEBERG_TABLE)

    @property
    def openable(self) -> bool:
        """Can be opened as a table: a Parquet file, a folder (dataset) or a Delta/Iceberg table."""
        return self.kind != FILE

    @property
    def is_hidden(self) -> bool:
        """``_delta_log``, ``_SUCCESS``, ``.crc`` files and the like."""
        return self.name.startswith(("_", "."))


@dataclass
class Listing:
    protocol: str
    path: str  # "" for the list of buckets
    entries: list[Entry] = field(default_factory=list)
    table: str | None = None  # this folder itself is a Delta/Iceberg table

    @property
    def parquet_files(self) -> int:
        return sum(1 for e in self.entries if e.kind == PARQUET)


def _natural_key(s: str):
    return [int(t) if t.isdigit() else t.lower() for t in re.split(r"(\d+)", s)]


def filesystem(protocol: str, storage_options: dict | None = None):
    """A fresh fsspec filesystem for ``protocol`` with these options (never a cached instance)."""
    import fsspec

    if protocol in ("s3", "s3a"):
        from .connections import check_s3fs

        check_s3fs()
    return fsspec.filesystem(protocol, skip_instance_cache=True, **(storage_options or {}))


def split_url(url: str) -> tuple[str, str]:
    """``s3://bucket/a/b.parquet`` -> ``("s3", "bucket/a/b.parquet")``; a plain path is ``file``."""
    url = (url or "").strip()
    if "://" in url:
        proto, rest = url.split("://", 1)
        return proto.lower(), rest
    return "file", url


def start_folder(path: str) -> str:
    """The folder to show for a typed path: a file's folder, a glob's fixed part, or the path itself."""
    p = (path or "").strip()
    if any(ch in p for ch in "*?["):
        p = re.split(r"[*?\[]", p, maxsplit=1)[0]
        return p.rsplit("/", 1)[0] if "/" in p else ""
    p = p.rstrip("/")
    if p.lower().endswith(PARQUET_EXTENSIONS) or p.endswith(".json"):
        return p.rsplit("/", 1)[0] if "/" in p else ""
    return p


def parent(path: str) -> str:
    p = path.rstrip("/")
    return p.rsplit("/", 1)[0] if "/" in p else ""


def to_url(protocol: str, path: str) -> str:
    if protocol in ("file", "local"):
        return path
    return f"{protocol}://{path}"


def _kind(info: dict, at_root: bool) -> str:
    typ = str(info.get("type", "file")).lower()
    if typ in ("directory", "dir", "bucket", "container"):
        return BUCKET if at_root else FOLDER
    name = info["name"].rstrip("/").rsplit("/", 1)[-1]
    return PARQUET if name.lower().endswith(PARQUET_EXTENSIONS) else FILE


def list_folder(fs, path: str, protocol: str = "", refresh: bool = False) -> Listing:
    """One level of ``path`` (``""``: the buckets or containers). Folders come first, then files, by name."""
    if protocol in ("file", "local"):
        # fsspec's own form: forward slashes, also on Windows (C:/Users/...)
        path = fs._strip_protocol(path.strip() or "/").rstrip("/") or "/"  # noqa: SLF001
    else:
        path = path.strip().strip("/")
    if refresh:
        try:
            fs.invalidate_cache(path or None)
        except Exception:  # noqa: BLE001 - not every filesystem caches listings
            pass
    at_root = path == "" and protocol not in ("file", "local", "memory")
    infos = fs.ls(path, detail=True)
    out = Listing(protocol, path)
    seen = set()
    for info in infos:
        full = str(info["name"]).rstrip("/")
        if protocol not in ("file", "local"):
            full = full.lstrip("/") if protocol != "memory" else full
        name = full.rsplit("/", 1)[-1]
        if not name or full.rstrip("/") == path.rstrip("/") or full in seen:
            continue  # some stores list the folder itself, or a folder twice (prefix and marker object)
        seen.add(full)
        kind = _kind(info, at_root)
        size = info.get("size") if kind in (PARQUET, FILE) else None
        out.entries.append(Entry(name, full, kind, size, file_mtime(info) if kind in (PARQUET, FILE) else None))
    out.entries.sort(key=lambda e: (not e.is_folder, _natural_key(e.name)))
    names = {e.name for e in out.entries if e.is_folder}
    if "_delta_log" in names:
        out.table = DELTA_TABLE
    elif "metadata" in names:
        out.table = _iceberg_kind(fs, posixpath.join(path, "metadata"))
    return out


def _iceberg_kind(fs, meta: str) -> str | None:
    try:
        return ICEBERG_TABLE if any(str(n).endswith(".metadata.json") for n in fs.ls(meta, detail=False)) else None
    except Exception:  # noqa: BLE001
        return None


def table_kind(fs, path: str) -> str | None:
    """``DELTA_TABLE`` / ``ICEBERG_TABLE`` when folder ``path`` is a table, else None."""
    try:
        if fs.exists(posixpath.join(path, "_delta_log")):
            return DELTA_TABLE
        meta = posixpath.join(path, "metadata")
        if fs.exists(meta):
            return _iceberg_kind(fs, meta)
    except Exception:  # noqa: BLE001 - permission errors and the like: just not marked
        return None
    return None


def probe_tables(fs, listing: Listing, limit: int = MAX_PROBES, cancelled=lambda: False) -> dict[str, str]:
    """Which sub-folders of ``listing`` are Delta/Iceberg tables: ``{path: kind}``."""
    out = {}
    folders = [e for e in listing.entries if e.kind == FOLDER and not e.is_hidden][:limit]
    for e in folders:
        if cancelled():
            break
        kind = table_kind(fs, e.path)
        if kind:
            out[e.path] = kind
    return out


def format_listing(listing: Listing, show_hidden: bool = False) -> str:
    """Text for ``parquet-profiler --ls``."""
    from .stats import human_bytes

    where = to_url(listing.protocol, listing.path) if listing.path else f"{listing.protocol}:// " + \
        ROOT_NAMES.get(listing.protocol, "folders")
    lines = [where + (f"  ({KIND_LABELS[listing.table]}: open this folder)" if listing.table else "")]
    shown = [e for e in listing.entries if show_hidden or not e.is_hidden]
    for e in shown:
        size = human_bytes(e.size) if e.size is not None else ""
        when = e.mtime.astimezone().strftime("%Y-%m-%d %H:%M") if e.mtime else ""
        name = e.name + ("/" if e.is_folder else "")
        lines.append(f"  {KIND_LABELS[e.kind]:<16} {size:>10}  {when:16}  {name}")
    hidden = len(listing.entries) - len(shown)
    lines.append(f"{len(shown):,} item(s)" + (f", {hidden:,} hidden (names starting with _ or .)" if hidden else ""))
    return "\n".join(lines)
