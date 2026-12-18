"""Delta Lake and Apache Iceberg tables: find the Parquet files of a snapshot, list the history.

Both formats keep a log of *snapshots* (versions) next to the Parquet data
files. Opening a table means reading that log to find which data files make up
the chosen snapshot (the latest by default), then reading those files like any
other folder. Old snapshots stay readable until the table is vacuumed or its
snapshots expire, which gives *time travel*.

Everything goes through the same fsspec filesystem as the rest of the app, so
saved connections (MinIO, S3, GCS, Azure) work unchanged.

* **Delta Lake**: ``_delta_log/NNNNNNNNNNNNNNNNNNNN.json`` commits plus Parquet
  checkpoints. Partition values come from the log. Deletion vectors are applied
  (see :mod:`.deletes`). Not supported yet: column mapping (the app says so
  instead of showing wrong rows).
* **Iceberg**: ``metadata/*.metadata.json`` -> manifest list -> manifests (Avro,
  needs ``fastavro``). Position and equality delete files (merge-on-read) are
  applied. Not supported yet: v3 deletion vectors (Puffin) and reading renamed
  columns from older files.
"""

from __future__ import annotations

import json
import posixpath
import re
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Any
from urllib.parse import unquote

from . import deletes as _del

DELTA = "delta"
ICEBERG = "iceberg"
FORMAT_NAMES = {DELTA: "Delta Lake", ICEBERG: "Iceberg"}

_DELTA_COMMIT = re.compile(r"^(\d{20})\.json$")
_DELTA_CHECKPOINT = re.compile(r"^(\d{20})\.checkpoint(?:\.(\d{10})\.(\d{10}))?\.parquet$")
_ICEBERG_META = re.compile(r"^(?:v?(\d+)[-.]?)?.*\.metadata\.json$")

# Delta reader features this module handles (others are refused with a clear message)
_DELTA_FEATURES_OK = {"timestampNtz", "vacuumProtocolCheck", "deletionVectors", "columnMapping", "typeWidening",
                      "typeWidening-preview", "checkpointProtection", "v2Checkpoint"}


class TableFormatError(Exception):
    """The table uses a feature this app can't read correctly yet, or its log is damaged."""


@dataclass
class Snapshot:
    id: int  # Delta version, or Iceberg snapshot id
    timestamp: datetime | None
    operation: str = ""
    summary: str = ""  # short human-readable details
    current: bool = False  # the table's latest snapshot
    parent: int | None = None


@dataclass
class TableFile:
    path: str  # fs path (protocol stripped)
    size: int | None = None
    rows: int | None = None
    mtime: datetime | None = None
    partition: dict[str, Any] = field(default_factory=dict)  # raw values (Delta: strings)
    labels: dict[str, str] = field(default_factory=dict)  # display values for the partition view
    deleted: Any = None  # deletes.Positions: rows of this file deleted by a deletion vector / delete file

    @property
    def deleted_rows(self) -> int:
        return len(self.deleted) if self.deleted else 0

    @property
    def live_rows(self) -> int | None:
        return None if self.rows is None else self.rows - self.deleted_rows


@dataclass
class TableSnapshot:
    """What a table looks like at one snapshot."""

    format: str
    root: str  # fs path of the table folder
    snapshot: Snapshot
    files: list[TableFile]
    history: list[Snapshot]
    partition_columns: dict[str, str] = field(default_factory=dict)  # Delta: name -> DuckDB type (added to rows)
    partition_fields: list[str] = field(default_factory=list)  # names shown in the partition view
    schema_note: str = ""
    delete_files: int = 0  # deletion vectors (Delta) or delete files (Iceberg) applied

    @property
    def deleted_rows(self) -> int:
        return sum(f.deleted_rows for f in self.files)

    @property
    def delete_note(self) -> str:
        """Short text such as "1,204 deleted rows hidden (3 deletion vectors)", or ""."""
        n = self.deleted_rows
        if not n and not self.delete_files:
            return ""
        what = "deletion vector" if self.format == DELTA else "delete file"
        files = f" ({self.delete_files:,} {what}{'s' if self.delete_files != 1 else ''})" if self.delete_files else ""
        return f"{n:,} deleted row{'s' if n != 1 else ''} hidden{files}"

    @property
    def label(self) -> str:
        what = "version" if self.format == DELTA else "snapshot"
        cur = "" if self.snapshot.current else ", not the latest"
        return f"{FORMAT_NAMES[self.format]} {what} {self.snapshot.id}{cur}"


# ------------------------------------------------------------------ detection
def detect(fs, path: str) -> tuple[str, str] | None:
    """``(format, table root)`` when ``path`` is a Delta or Iceberg table (or an Iceberg metadata file)."""
    p = path.rstrip("/")
    if p.endswith(".metadata.json"):
        root = posixpath.dirname(posixpath.dirname(p))
        return ICEBERG, root
    try:
        if fs.isdir(posixpath.join(p, "_delta_log")):
            return DELTA, p
        meta = posixpath.join(p, "metadata")
        if fs.isdir(meta) and any(n.endswith(".metadata.json") for n in _names(fs, meta)):
            return ICEBERG, p
    except Exception:  # noqa: BLE001 - e.g. http has no folders
        return None
    return None


def _names(fs, folder: str) -> list[str]:
    return [posixpath.basename(x.rstrip("/")) for x in fs.ls(folder, detail=False)]


def parse_as_of(text: str | int | None) -> int | datetime | None:
    """``12`` (version / snapshot id) or an ISO date/time (``2026-12-01``, ``2026-12-01T10:00``) or None."""
    if text is None or text == "":
        return None
    if isinstance(text, (int, datetime)):
        return text
    t = str(text).strip()
    if re.fullmatch(r"-?\d+", t):
        return int(t)
    try:
        d = datetime.fromisoformat(t.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"'{text}' is neither a version number nor a date/time like 2026-12-01T10:00") from exc
    return d if d.tzinfo else d.astimezone()  # naive: local time


def load(fs, fmt: str, root: str, as_of: int | datetime | None = None, metadata_file: str | None = None) -> TableSnapshot:
    if fmt == DELTA:
        return load_delta(fs, root, as_of)
    return load_iceberg(fs, root, as_of, metadata_file)


def _ms(v) -> datetime | None:
    try:
        return datetime.fromtimestamp(int(v) / 1000, tz=timezone.utc)
    except (TypeError, ValueError, OverflowError, OSError):
        return None


def _abs(fs, root: str, path: str) -> str:
    """A data file path from a log (relative and URL-encoded, or a full URI) as an fs path."""
    if "://" in path or path.startswith("file:"):
        return fs._strip_protocol(path)  # noqa: SLF001 - fsspec's public-in-practice helper
    return posixpath.join(root, unquote(path))


# ====================================================================== Delta
_DELTA_TYPES = {
    "string": "VARCHAR", "long": "BIGINT", "integer": "INTEGER", "short": "SMALLINT", "byte": "TINYINT",
    "double": "DOUBLE", "float": "FLOAT", "boolean": "BOOLEAN", "date": "DATE", "binary": "BLOB",
    "timestamp": "TIMESTAMPTZ", "timestamp_ntz": "TIMESTAMP",
}


def _delta_type(t) -> str:
    if isinstance(t, str):
        if t.startswith("decimal"):
            return t.upper()
        return _DELTA_TYPES.get(t, "VARCHAR")
    return "VARCHAR"


def _delta_log_files(fs, root: str) -> tuple[dict[int, str], dict[int, list[str]]]:
    log = posixpath.join(root, "_delta_log")
    commits: dict[int, str] = {}
    checkpoints: dict[int, list[str]] = {}
    for name in _names(fs, log):
        m = _DELTA_COMMIT.match(name)
        if m:
            commits[int(m.group(1))] = posixpath.join(log, name)
            continue
        m = _DELTA_CHECKPOINT.match(name)
        if m:
            checkpoints.setdefault(int(m.group(1)), []).append(posixpath.join(log, name))
    # a multi-part checkpoint counts only when all its parts are there
    for v, parts in list(checkpoints.items()):
        m = _DELTA_CHECKPOINT.match(posixpath.basename(parts[0]))
        if m.group(3) and len(parts) != int(m.group(3)):
            del checkpoints[v]
    return commits, checkpoints


def _json_lines(raw: bytes) -> list[dict]:
    return [json.loads(line) for line in raw.decode("utf-8").splitlines() if line.strip()]


def _delta_commit_infos(fs, commits: dict[int, str], versions: list[int]) -> dict[int, list[dict]]:
    paths = [commits[v] for v in versions]
    raw = fs.cat(paths) if len(paths) > 1 else {paths[0]: fs.cat(paths[0])} if paths else {}
    by_path = {fs._strip_protocol(k): v for k, v in raw.items()}  # noqa: SLF001
    out = {}
    for v in versions:
        data = by_path.get(fs._strip_protocol(commits[v]))  # noqa: SLF001
        out[v] = _json_lines(data) if data is not None else []
    return out


def _delta_summary(info: dict) -> tuple[str, str]:
    ci = info or {}
    op = ci.get("operation", "")
    metrics = ci.get("operationMetrics") or {}
    bits = []
    for key, label in (("numOutputRows", "rows written"), ("num_added_rows", "rows written"),
                       ("numDeletedRows", "rows deleted"), ("num_deleted_rows", "rows deleted"),
                       ("numUpdatedRows", "rows updated"), ("num_updated_rows", "rows updated"),
                       ("numAddedFiles", "files added"), ("num_added_files", "files added"),
                       ("numRemovedFiles", "files removed"), ("num_removed_files", "files removed")):
        if key in metrics and not any(b.endswith(label) for b in bits):
            bits.append(f"{metrics[key]} {label}")
    params = ci.get("operationParameters") or {}
    if "mode" in params:
        bits.insert(0, f"mode {params['mode']}")
    if "predicate" in params and params["predicate"]:
        bits.append(f"where {params['predicate']}")
    return op, ", ".join(str(b) for b in bits)


def delta_history(fs, root: str, commits: dict[int, str] | None = None, limit: int = 500) -> list[Snapshot]:
    """Newest first; at most ``limit`` versions (commitInfo from each commit file)."""
    if commits is None:
        commits, _ = _delta_log_files(fs, root)
    versions = sorted(commits)[-limit:]
    infos = _delta_commit_infos(fs, commits, versions)
    latest = max(commits) if commits else None
    out = []
    for v in reversed(versions):
        ci = next((a["commitInfo"] for a in infos[v] if "commitInfo" in a), {})
        op, summary = _delta_summary(ci)
        out.append(Snapshot(v, _ms(ci.get("timestamp")), op, summary, v == latest, v - 1 if v else None))
    return out


def load_delta(fs, root: str, as_of: int | datetime | None = None) -> TableSnapshot:
    import pyarrow.parquet as pq

    commits, checkpoints = _delta_log_files(fs, root)
    if not commits and not checkpoints:
        raise TableFormatError(f"{root}/_delta_log has no commits")
    latest = max(list(commits) + list(checkpoints))
    history = delta_history(fs, root, commits)

    if as_of is None:
        version = latest
    elif isinstance(as_of, datetime):
        older = [s for s in history if s.timestamp is not None and s.timestamp <= as_of]
        if not older:
            raise TableFormatError(f"No version of this table is as old as {as_of:%Y-%m-%d %H:%M}")
        version = max(s.id for s in older)
    else:
        version = int(as_of)
        if version < 0 or version > latest:
            raise TableFormatError(f"Version {version} doesn't exist (latest is {latest})")

    cps = [v for v in checkpoints if v <= version]
    start = max(cps) if cps else -1
    if start < 0 and 0 not in commits:
        raise TableFormatError(f"Version {version} can't be rebuilt: its early log files were cleaned up")
    missing = [v for v in range(start + 1, version + 1) if v not in commits]
    if missing:
        raise TableFormatError(f"Version {version} can't be rebuilt: log files {missing[:3]} are missing "
                               "(older versions are removed by log cleanup)")

    active: dict[str, dict] = {}
    metadata: dict | None = None
    protocol: dict | None = None
    if start >= 0:
        cols = ["add", "metaData", "protocol"]
        for part in checkpoints[start]:
            with fs.open(part, "rb") as fh:
                pf = pq.ParquetFile(fh)
                have = [c for c in cols if c in pf.schema_arrow.names]
                tbl = pf.read(columns=have)
            for name in have:
                for item in tbl.column(name).to_pylist():
                    if item is None:
                        continue
                    if name == "add":
                        pv = item.get("partitionValues") or {}
                        item["partitionValues"] = dict(pv) if isinstance(pv, list) else pv
                        active[item["path"]] = item
                    elif name == "metaData":
                        metadata = item
                    else:
                        protocol = item
    actions = _delta_commit_infos(fs, commits, list(range(start + 1, version + 1)))
    for v in range(start + 1, version + 1):
        # a commit is a set of actions: a file re-added with a new deletion vector may be
        # listed before its own remove, so removes go first
        for a in actions[v]:
            if "remove" in a:
                active.pop(a["remove"]["path"], None)
        for a in actions[v]:
            if "add" in a:
                active[a["add"]["path"]] = a["add"]
            elif "metaData" in a:
                metadata = a["metaData"]
            elif "protocol" in a:
                protocol = a["protocol"]
    if metadata is None:
        raise TableFormatError("The Delta log has no table metadata")
    _check_delta_protocol(protocol or {}, metadata, active)

    schema = json.loads(metadata.get("schemaString") or "{}")
    types = {f["name"]: _delta_type(f.get("type")) for f in schema.get("fields", [])}
    part_cols = list(metadata.get("partitionColumns") or [])
    files = []
    for path, add in active.items():
        stats = add.get("stats")
        rows = None
        if stats:
            try:
                rows = json.loads(stats).get("numRecords")
            except (ValueError, AttributeError):
                rows = None
        pv = {k: (None if v in (None, "") and types.get(k) != "VARCHAR" else v)
              for k, v in (add.get("partitionValues") or {}).items()}
        files.append(TableFile(_abs(fs, root, path), add.get("size"), rows, _ms(add.get("modificationTime")), pv,
                               {k: "null" if v is None else str(v) for k, v in pv.items()}))
        dv = add.get("deletionVector")
        files[-1].deleted = dv if dv and dv.get("storageType") else None  # descriptor now, positions below
    with_dv = [f for f in files if f.deleted]
    if with_dv:
        try:
            found = _del.read_dvs(fs, root, [f.deleted for f in with_dv])
        except _del.DeleteFormatError as exc:
            raise TableFormatError(f"Deletion vectors of version {version} can't be read: {exc}") from exc
        for f, pos in zip(with_dv, found):
            f.deleted = pos or None
    files.sort(key=lambda f: f.path)
    snap = next((s for s in history if s.id == version), None) or Snapshot(version, None, current=version == latest)
    return TableSnapshot(DELTA, root, snap, files, history,
                         {c: types.get(c, "VARCHAR") for c in part_cols}, part_cols, delete_files=len(with_dv))


def _check_delta_protocol(protocol: dict, metadata: dict, active: dict) -> None:
    features = set(protocol.get("readerFeatures") or [])
    unknown = sorted(features - _DELTA_FEATURES_OK)
    if unknown or int(protocol.get("minReaderVersion", 1)) > 3:
        raise TableFormatError("This Delta table needs reader features the app doesn't support yet: "
                               + (", ".join(unknown) or f"reader version {protocol.get('minReaderVersion')}"))
    mode = (metadata.get("configuration") or {}).get("delta.columnMapping.mode", "none")
    if mode not in (None, "", "none"):
        raise TableFormatError(f"This Delta table uses column mapping (mode '{mode}'), which the app can't read "
                               "yet: its files store columns under internal names.")


# ==================================================================== Iceberg
def _iceberg_metadata_file(fs, root: str) -> str:
    meta = posixpath.join(root, "metadata")
    hint = posixpath.join(meta, "version-hint.text")
    try:
        if fs.exists(hint):
            v = fs.cat(hint).decode().strip()
            for cand in (f"v{v}.metadata.json", f"{v}.metadata.json"):
                if fs.exists(posixpath.join(meta, cand)):
                    return posixpath.join(meta, cand)
    except Exception:  # noqa: BLE001 - fall back to listing
        pass
    infos = fs.ls(meta, detail=True)
    cands = []
    for info in infos:
        name = posixpath.basename(info["name"].rstrip("/"))
        m = _ICEBERG_META.match(name)
        if m:
            num = int(m.group(1)) if m.group(1) else -1
            cands.append((num, str(info.get("LastModified") or info.get("mtime") or ""), info["name"]))
    if not cands:
        raise TableFormatError(f"No *.metadata.json in {meta}")
    return max(cands)[2]


def _avro_records(fs, path: str) -> list[dict]:
    try:
        import fastavro
    except ImportError as exc:
        raise TableFormatError('Iceberg tables need the fastavro package: pip install -e ".[iceberg]"') from exc
    with fs.open(path, "rb") as fh:
        return list(fastavro.reader(fh))


_EPOCH = date(1970, 1, 1)


def _iceberg_label(transform: str, value) -> str:
    if value is None:
        return "null"
    try:
        if transform == "day":
            return (_EPOCH + timedelta(days=int(value))).isoformat()
        if transform == "month":
            y, m = divmod(int(value), 12)
            return f"{1970 + y:04d}-{m + 1:02d}"
        if transform == "year":
            return str(1970 + int(value))
        if transform == "hour":
            return (datetime(1970, 1, 1) + timedelta(hours=int(value))).strftime("%Y-%m-%d %H:00")
    except (TypeError, ValueError, OverflowError):
        pass
    if isinstance(value, bytes):
        return value.hex()
    return str(value)


def load_iceberg(fs, root: str, as_of: int | datetime | None = None, metadata_file: str | None = None) -> TableSnapshot:
    mpath = metadata_file or _iceberg_metadata_file(fs, root)
    meta = json.loads(fs.cat(mpath))
    snaps = meta.get("snapshots") or []
    current_id = meta.get("current-snapshot-id")
    if current_id in (None, -1) and snaps:
        current_id = snaps[-1]["snapshot-id"]
    history = []
    for s in sorted(snaps, key=lambda s: s.get("timestamp-ms", 0), reverse=True):
        summ = s.get("summary") or {}
        bits = [f"{summ[k]} {label}" for k, label in (("added-records", "rows added"), ("deleted-records", "rows deleted"),
                                                       ("added-data-files", "files added"),
                                                       ("deleted-data-files", "files removed"),
                                                       ("total-records", "rows in total")) if k in summ]
        history.append(Snapshot(int(s["snapshot-id"]), _ms(s.get("timestamp-ms")), summ.get("operation", ""),
                                ", ".join(bits), s["snapshot-id"] == current_id, s.get("parent-snapshot-id")))
    if not snaps:
        empty = Snapshot(0, None, "empty", "no snapshots yet", True)
        return TableSnapshot(ICEBERG, root, empty, [], [empty])

    if as_of is None:
        snap_id = current_id
    elif isinstance(as_of, datetime):
        older = [s for s in history if s.timestamp is not None and s.timestamp <= as_of]
        if not older:
            raise TableFormatError(f"No snapshot of this table is as old as {as_of:%Y-%m-%d %H:%M}")
        snap_id = max(older, key=lambda s: s.timestamp).id
    else:
        snap_id = int(as_of)
    raw = next((s for s in snaps if int(s["snapshot-id"]) == snap_id), None)
    if raw is None:
        raise TableFormatError(f"Snapshot {snap_id} doesn't exist (or has expired)")

    # partition spec of each spec id: field name -> transform
    specs = {}
    for spec in meta.get("partition-specs") or [{"spec-id": 0, "fields": meta.get("partition-spec") or []}]:
        specs[spec.get("spec-id", 0)] = {f["name"]: str(f.get("transform", "identity")) for f in spec.get("fields", [])}
    fields = []
    for spec in specs.values():
        fields += [n for n in spec if n not in fields]

    if "manifest-list" in raw:
        manifests = _avro_records(fs, fs._strip_protocol(raw["manifest-list"]))  # noqa: SLF001
    else:  # v1 tables may list manifests inline
        manifests = [{"manifest_path": p, "content": 0, "partition_spec_id": 0} for p in raw.get("manifests", [])]
    files = []
    seqs: dict[str, dict] = {}  # data file path -> its sequence number, spec and partition
    delete_entries: list[dict] = []
    for man in manifests:
        entries = _avro_records(fs, fs._strip_protocol(man["manifest_path"]))  # noqa: SLF001
        spec_id = man.get("partition_spec_id", 0) or 0
        spec = specs.get(spec_id, {})
        man_seq = int(man.get("sequence_number") or 0)
        for e in entries:
            if e.get("status") == 2:  # deleted in this snapshot
                continue
            df = e["data_file"]
            seq = e.get("sequence_number")
            seq = man_seq if seq is None else int(seq)  # null: inherited from the manifest
            content = int(df.get("content", 0) or 0)
            if int(man.get("content", 0) or 0) != 0 or content != 0:
                delete_entries.append({"content": content or 1, "df": df, "seq": seq, "spec": spec_id})
                continue
            if str(df.get("file_format", "PARQUET")).upper() != "PARQUET":
                raise TableFormatError(f"Only Parquet data files are supported, not {df.get('file_format')}")
            part = dict(df.get("partition") or {})
            labels = {k: _iceberg_label(spec.get(k, "identity").split("[")[0], v) for k, v in part.items()}
            path = fs._strip_protocol(df["file_path"])  # noqa: SLF001
            files.append(TableFile(path, df.get("file_size_in_bytes"), df.get("record_count"), None, part, labels))
            seqs[path] = {"path": path, "seq": seq, "spec": spec_id,
                          "part": _del.partition_key(part) if spec else None}
    n_deletes = _apply_iceberg_deletes(fs, meta, files, seqs, delete_entries) if delete_entries else 0
    files.sort(key=lambda f: f.path)
    snap = next(s for s in history if s.id == snap_id)
    note = ""
    if meta.get("format-version", 1) >= 2 and len(meta.get("schemas") or []) > 1:
        note = "Columns renamed after files were written show as empty in those files."
    return TableSnapshot(ICEBERG, root, snap, files, history, {}, fields, note, delete_files=n_deletes)


def _iceberg_field_names(meta: dict) -> dict[int, str]:
    """Top-level field id -> column name in the table's current schema."""
    schemas = meta.get("schemas") or ([meta["schema"]] if "schema" in meta else [])
    cur = meta.get("current-schema-id", 0)
    schema = next((s for s in schemas if s.get("schema-id", 0) == cur), schemas[-1] if schemas else {})
    return {int(f["id"]): f["name"] for f in schema.get("fields", [])}


def _apply_iceberg_deletes(fs, meta: dict, files: list[TableFile], seqs: dict[str, dict],
                           entries: list[dict]) -> int:
    """Resolve position and equality delete files to row positions on ``files``. Returns delete files used."""
    for e in entries:
        fmt = str(e["df"].get("file_format", "PARQUET")).upper()
        if fmt == "PUFFIN":
            raise TableFormatError("This Iceberg snapshot uses v3 deletion vectors (Puffin files), which the app "
                                   "can't read yet, so it would show deleted rows. Open an older snapshot, or "
                                   "rewrite the table's data files (rewrite_data_files).")
        if fmt != "PARQUET":
            raise TableFormatError(f"Only Parquet delete files are supported, not {fmt}")
    wanted = {_del.norm_path(f.path, fs): f.path for f in files}
    found: dict[str, list] = {}
    used = 0
    try:
        for e in (e for e in entries if e["content"] == 1):
            got = _del.read_position_deletes(fs, fs._strip_protocol(e["df"]["file_path"]), wanted)  # noqa: SLF001
            hit = False
            for path, pos in got.items():
                if seqs[path]["seq"] <= e["seq"]:  # a position delete applies to files up to its own sequence
                    found.setdefault(path, []).append(pos)
                    hit = True
            used += hit
        groups: dict[tuple, list[dict]] = {}
        for e in (e for e in entries if e["content"] == 2):
            ids = tuple(int(i) for i in (e["df"].get("equality_ids") or []))
            if not ids:
                raise TableFormatError("An Iceberg equality delete file names no columns")
            part = dict(e["df"].get("partition") or {})
            groups.setdefault(ids, []).append({"path": fs._strip_protocol(e["df"]["file_path"]),  # noqa: SLF001
                                               "seq": e["seq"], "spec": e["spec"],
                                               "part": _del.partition_key(part) if part else None})
        names = _iceberg_field_names(meta) if groups else {}
        url = fs.unstrip_protocol
        local = bool({"file", "local"} & set(fs.protocol if isinstance(fs.protocol, (tuple, list)) else (fs.protocol,)))
        for ids, dels in groups.items():
            missing = [i for i in ids if i not in names]
            if missing:
                raise TableFormatError(f"Equality deletes use field ids {missing}, which are not top-level columns of "
                                       "the current schema; the app can't apply them.")
            got = _del.resolve_equality_deletes(fs, list(seqs.values()), dels, [names[i] for i in ids],
                                                (lambda p: p) if local else url)
            for path, pos in got.items():
                found.setdefault(path, []).append(pos)
            used += len(dels)
    except _del.DeleteFormatError as exc:
        raise TableFormatError(str(exc)) from exc
    except (OSError, ValueError, KeyError) as exc:
        raise TableFormatError(f"The snapshot's delete files can't be read: {exc}") from exc
    for f in files:
        parts = found.get(f.path)
        if parts:
            merged = parts[0]
            for p in parts[1:]:
                merged = _del.merge(merged, p)
            f.deleted = merged or None
    return used
