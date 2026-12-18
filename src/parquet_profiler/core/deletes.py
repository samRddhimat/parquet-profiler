"""Row-level deletes of Delta Lake and Iceberg tables.

Both formats can delete or replace rows *without rewriting the data file*:

* **Delta Lake deletion vectors**: an ``add`` action carries a ``deletionVector``
  descriptor pointing at a compressed bitmap (RoaringBitmap) of the deleted row
  positions in that file. The bitmap is inline in the log (``storageType`` ``i``,
  Z85 text) or in a ``deletion_vector_<uuid>.bin`` file next to the data
  (``u``, or an absolute path for ``p``).
* **Iceberg merge-on-read**: *position delete files* list ``(file_path, pos)``
  pairs; *equality delete files* list key values (``id = 7``) that delete every
  matching row written earlier (lower sequence number) in the same partition.

Every kind is turned into the same thing: for each data file, a sorted array of
deleted row positions (0-based, inside that file). Equality deletes are resolved
to positions once, when the table is opened, by scanning only their key columns
with DuckDB.

The positions are used in two places:

* :class:`~parquet_profiler.core.reader.ParquetReader` drops them from each
  decoded batch (:func:`drop_deleted`), so the table shows only live rows;
* DuckDB (filters, profiles, rules, diffs, ...) reads them from a small local
  Parquet *sidecar* (:func:`write_sidecar`) and leaves them out with an anti
  join on ``(filename, file_row_number)``.

Only the standard library and pyarrow are used, so no new dependency is needed.
"""

from __future__ import annotations

import atexit
import bisect
import json
import os
import posixpath
import shutil
import struct
import tempfile
import threading
import uuid
import zlib
from array import array
from concurrent.futures import ThreadPoolExecutor
from typing import Iterable

import pyarrow as pa

Positions = array  # array('q'), sorted, unique


class DeleteFormatError(Exception):
    """A delete file or deletion vector could not be read."""


# ----------------------------------------------------------------- positions
def positions(values: Iterable[int]) -> Positions:
    """Sorted, de-duplicated ``array('q')`` of row positions."""
    vals = values if isinstance(values, array) else array("q", values)
    if any(vals[i] >= vals[i + 1] for i in range(len(vals) - 1)):
        vals = array("q", sorted(set(vals)))
    return vals


def merge(a: Positions | None, b: Positions | None) -> Positions | None:
    if not a:
        return b or None
    if not b:
        return a
    return array("q", sorted(set(a).union(b)))


def count_between(deleted: Positions | None, start: int, stop: int) -> int:
    """How many deleted positions fall in ``[start, stop)``."""
    if not deleted:
        return 0
    return bisect.bisect_left(deleted, stop) - bisect.bisect_left(deleted, start)


def drop_deleted(tbl, deleted: Positions | None, first_row: int):
    """``tbl`` (a Table or RecordBatch holding file rows ``first_row ...``) without its deleted rows."""
    n = tbl.num_rows
    if not deleted or not n:
        return tbl
    lo = bisect.bisect_left(deleted, first_row)
    hi = bisect.bisect_left(deleted, first_row + n)
    if lo == hi:
        return tbl
    keep = [True] * n
    for p in deleted[lo:hi]:
        keep[p - first_row] = False
    return tbl.filter(pa.array(keep, pa.bool_()))


# ---------------------------------------------------------------------- Z85
_Z85 = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#"
_Z85_INDEX = {c: i for i, c in enumerate(_Z85)}


def z85_decode(text: str) -> bytes:
    if len(text) % 5:
        raise DeleteFormatError(f"Z85 text must be a multiple of 5 characters, not {len(text)}")
    out = bytearray()
    try:
        for i in range(0, len(text), 5):
            v = 0
            for c in text[i:i + 5]:
                v = v * 85 + _Z85_INDEX[c]
            out += v.to_bytes(4, "big")
    except (KeyError, OverflowError) as exc:
        raise DeleteFormatError("Invalid Z85 text in a deletion vector") from exc
    return bytes(out)


# ------------------------------------------------------------------ Roaring
_SERIAL_COOKIE_NO_RUN = 12346
_SERIAL_COOKIE = 12347
_NO_OFFSET_THRESHOLD = 4


def roaring32(buf: bytes, pos: int = 0) -> tuple[list[int], int]:
    """Values of a 32-bit RoaringBitmap in the portable format starting at ``buf[pos]``, and the end position."""
    try:
        (cookie,) = struct.unpack_from("<I", buf, pos)
        if cookie & 0xFFFF == _SERIAL_COOKIE:
            n = (cookie >> 16) + 1
            pos += 4
            run_flags = buf[pos:pos + (n + 7) // 8]
            pos += (n + 7) // 8
            has_offsets = n >= _NO_OFFSET_THRESHOLD
        elif cookie == _SERIAL_COOKIE_NO_RUN:
            (n,) = struct.unpack_from("<I", buf, pos + 4)
            pos += 8
            run_flags = b""
            has_offsets = True
        else:
            raise DeleteFormatError(f"Not a RoaringBitmap (cookie {cookie})")
        header = struct.unpack_from(f"<{2 * n}H", buf, pos)
        pos += 4 * n
        if has_offsets:
            pos += 4 * n
        out: list[int] = []
        for i in range(n):
            base = header[2 * i] << 16
            card = header[2 * i + 1] + 1
            if run_flags and run_flags[i // 8] >> (i % 8) & 1:
                (runs,) = struct.unpack_from("<H", buf, pos)
                pairs = struct.unpack_from(f"<{2 * runs}H", buf, pos + 2)
                pos += 2 + 4 * runs
                for j in range(runs):
                    start = base + pairs[2 * j]
                    out.extend(range(start, start + pairs[2 * j + 1] + 1))
            elif card <= 4096:
                vals = struct.unpack_from(f"<{card}H", buf, pos)
                pos += 2 * card
                out.extend(base + v for v in vals)
            else:
                bits = bin(int.from_bytes(buf[pos:pos + 8192], "little"))[:1:-1]
                pos += 8192
                out.extend(base + j for j, c in enumerate(bits) if c == "1")
        return out, pos
    except struct.error as exc:
        raise DeleteFormatError("A RoaringBitmap is cut short") from exc


DV_MAGIC = 1681511377


def roaring_array(buf: bytes) -> Positions:
    """Delta's ``RoaringBitmapArray`` (magic number, then 64-bit portable format) as positions."""
    if len(buf) < 12:
        raise DeleteFormatError("Deletion vector is too short")
    (magic,) = struct.unpack_from("<i", buf, 0)
    if magic != DV_MAGIC:
        raise DeleteFormatError(f"Unknown deletion vector format (magic number {magic})")
    (count,) = struct.unpack_from("<q", buf, 4)
    pos = 12
    out = array("q")
    for _ in range(count):
        (high,) = struct.unpack_from("<I", buf, pos)
        vals, pos = roaring32(buf, pos + 4)
        hi = high << 32
        out.extend(hi + v for v in vals) if hi else out.extend(vals)
    return positions(out)


# -------------------------------------------------------------------- Delta
def dv_key(dv: dict | None) -> str | None:
    """Unique id of a deletion vector (``None`` for a file without one)."""
    if not dv:
        return None
    key = f"{dv.get('storageType')}{dv.get('pathOrInlineDv')}"
    return f"{key}@{dv['offset']}" if dv.get("offset") is not None else key


def dv_file(root: str, dv: dict, strip) -> str:
    """fs path of the ``.bin`` file of an on-disk deletion vector."""
    kind = dv.get("storageType")
    ref = str(dv.get("pathOrInlineDv") or "")
    if kind == "u":
        if len(ref) < 20:
            raise DeleteFormatError(f"Bad deletion vector reference '{ref}'")
        prefix, encoded = ref[:-20], ref[-20:]
        name = f"deletion_vector_{uuid.UUID(bytes=z85_decode(encoded))}.bin"
        return posixpath.join(root, prefix, name) if prefix else posixpath.join(root, name)
    if kind == "p":
        return strip(ref)
    raise DeleteFormatError(f"Unknown deletion vector storage type '{kind}'")


def read_dv(fs, root: str, dv: dict, data: bytes | None = None) -> Positions:
    """Deleted row positions of one Delta deletion vector descriptor.

    ``data`` is the whole ``.bin`` file when the caller has read it already.
    """
    kind = dv.get("storageType")
    if kind == "i":
        bitmap = z85_decode(str(dv.get("pathOrInlineDv") or ""))
    else:
        offset = int(dv.get("offset") or 1)
        size = int(dv["sizeInBytes"])
        if data is None:
            path = dv_file(root, dv, fs._strip_protocol)  # noqa: SLF001
            try:
                data = fs.cat_file(path, start=offset, end=offset + 4 + size + 4)
            except FileNotFoundError as exc:
                raise DeleteFormatError(f"Deletion vector file {path} is missing (was it vacuumed?)") from exc
            offset = 0
        chunk = data[offset:offset + 4 + size + 4]
        if len(chunk) < 4 + size:
            raise DeleteFormatError("Deletion vector file is cut short")
        (stored,) = struct.unpack_from(">i", chunk, 0)
        if stored != size:
            raise DeleteFormatError(f"Deletion vector size mismatch ({stored} vs {size} bytes)")
        bitmap = chunk[4:4 + size]
        if len(chunk) >= 8 + size:
            (crc,) = struct.unpack_from(">I", chunk, 4 + size)
            if crc != zlib.crc32(bitmap) & 0xFFFFFFFF:
                raise DeleteFormatError("Deletion vector checksum doesn't match (damaged file)")
    out = roaring_array(bitmap)
    card = dv.get("cardinality")
    if card is not None and int(card) != len(out):
        raise DeleteFormatError(f"Deletion vector has {len(out)} rows, its log entry says {card}")
    return out


def read_dvs(fs, root: str, dvs: list[dict], threads: int = 8) -> list[Positions]:
    """Positions of many deletion vectors; each ``.bin`` file is read once."""
    by_file: dict[str, list[int]] = {}
    out: list[Positions | None] = [None] * len(dvs)
    for i, dv in enumerate(dvs):
        if dv.get("storageType") == "i":
            out[i] = read_dv(fs, root, dv)
        else:
            by_file.setdefault(dv_file(root, dv, fs._strip_protocol), []).append(i)  # noqa: SLF001

    def one(item):
        path, idx = item
        if len(idx) == 1:
            return [(idx[0], read_dv(fs, root, dvs[idx[0]]))]
        try:
            data = fs.cat_file(path)
        except FileNotFoundError as exc:
            raise DeleteFormatError(f"Deletion vector file {path} is missing (was it vacuumed?)") from exc
        return [(i, read_dv(fs, root, dvs[i], data)) for i in idx]

    items = list(by_file.items())
    if items:
        with ThreadPoolExecutor(max_workers=max(1, min(threads, len(items)))) as ex:
            for res in ex.map(one, items):
                for i, p in res:
                    out[i] = p
    return out  # type: ignore[return-value]


# ------------------------------------------------------------------ Iceberg
def read_position_deletes(fs, path: str, wanted: dict[str, str]) -> dict[str, Positions]:
    """``(file_path, pos)`` rows of an Iceberg position delete file, for the data files in ``wanted``.

    ``wanted`` maps a normalised data file path (see :func:`norm_path`) to the
    key the result should use.
    """
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    with fs.open(path, "rb") as fh:
        tbl = pq.ParquetFile(fh).read(columns=["file_path", "pos"])
    out: dict[str, Positions] = {}
    if not tbl.num_rows:
        return out
    fp = tbl.column("file_path").combine_chunks()
    pos = tbl.column("pos").combine_chunks().cast(pa.int64())
    enc = fp.dictionary_encode() if not pa.types.is_dictionary(fp.type) else fp
    for i, name in enumerate(enc.dictionary.to_pylist()):
        key = wanted.get(norm_path(name, fs))
        if key is None:
            continue
        mask = pc.equal(enc.indices, pa.scalar(i, enc.indices.type))
        out[key] = positions(pc.filter(pos, mask).to_pylist())
    return out


def norm_path(path: str, fs) -> str:
    """A file path or URI without its protocol (``s3://b/k`` and ``s3a://b/k`` -> ``b/k``)."""
    p = str(path)
    if "://" in p:
        p = p.split("://", 1)[1]
        if p.startswith("/") and not p.startswith("//"):
            return p.rstrip("/")
    elif p.startswith("file:"):
        p = p[5:]
    try:
        return fs._strip_protocol(p).rstrip("/")  # noqa: SLF001
    except Exception:  # noqa: BLE001
        return p.rstrip("/")


def resolve_equality_deletes(fs, data: list[dict], deletes: list[dict], columns: list[str],
                             file_url) -> dict[str, Positions]:
    """Row positions deleted by equality delete files that all use the key ``columns``.

    ``data`` and ``deletes`` hold ``path``, ``seq`` (data sequence number),
    ``spec`` and ``part`` (partition, as JSON text, or None when unpartitioned).
    A delete removes rows of a data file written before it (lower sequence
    number) in the same partition, or in any partition when the delete file is
    unpartitioned. Nulls match nulls.
    """
    import duckdb

    from .query import _to_arrow, quote_ident, quote_str

    if not deletes or not data:
        return {}
    # data files that some delete can touch
    targets = []
    for d in data:
        if any(e["seq"] > d["seq"] and (e["part"] is None or (e["spec"] == d["spec"] and e["part"] == d["part"]))
               for e in deletes):
            targets.append(d)
    if not targets:
        return {}
    proto = fs.protocol if isinstance(fs.protocol, (tuple, list)) else (fs.protocol,)
    # fsspec's in-memory filesystem shares one file object between readers: read it with one thread
    con = duckdb.connect(config={"threads": 1} if "memory" in proto else {})
    try:
        if not {"file", "local"} & set(proto):
            con.register_filesystem(fs)
        dfiles = pa.table({"url": [file_url(d["path"]) for d in targets], "path": [d["path"] for d in targets],
                           "seq": [int(d["seq"]) for d in targets], "spec": [int(d["spec"]) for d in targets],
                           "part": [d["part"] for d in targets]})
        efiles = pa.table({"url": [file_url(e["path"]) for e in deletes], "seq": [int(e["seq"]) for e in deletes],
                           "spec": [int(e["spec"]) for e in deletes], "part": [e["part"] for e in deletes]})
        con.register("pp_dfiles", dfiles)
        con.register("pp_efiles", efiles)
        keys = ", ".join(quote_ident(c) for c in columns)
        dlist = "[" + ", ".join(quote_str(u) for u in dfiles.column("url").to_pylist()) + "]"
        elist = "[" + ", ".join(quote_str(u) for u in efiles.column("url").to_pylist()) + "]"
        on = " AND ".join(f"t.{quote_ident(c)} IS NOT DISTINCT FROM e.{quote_ident(c)}" for c in columns)
        sql = (f"SELECT DISTINCT f.path AS path, t.file_row_number AS pos "
               f"FROM read_parquet({dlist}, union_by_name=true, hive_partitioning=false) AS t "
               f"JOIN pp_dfiles f ON t.filename = f.url "
               f"JOIN (SELECT {keys}, filename AS efile FROM read_parquet({elist}, union_by_name=true, "
               f"hive_partitioning=false)) AS e ON {on} "
               f"JOIN pp_efiles g ON e.efile = g.url "
               f"WHERE g.seq > f.seq AND (g.part IS NULL OR (g.spec = f.spec AND g.part = f.part)) "
               f"ORDER BY 1, 2")
        try:
            res = _to_arrow(con.sql(sql))
        except Exception as exc:  # noqa: BLE001
            raise DeleteFormatError(f"Equality deletes on {', '.join(columns)} could not be applied: "
                                    f"{str(exc).strip().splitlines()[0]}") from exc
    finally:
        con.close()
    out: dict[str, list[int]] = {}
    for p, pos in zip(res.column("path").to_pylist(), res.column("pos").to_pylist()):
        out.setdefault(p, []).append(pos)
    return {p: array("q", v) for p, v in out.items()}


def partition_key(part: dict | None) -> str | None:
    """Partition tuple as comparable text (None when the spec has no fields)."""
    if not part:
        return None
    return json.dumps({k: (v.hex() if isinstance(v, bytes) else v) for k, v in sorted(part.items())},
                      default=str, sort_keys=True)


# ------------------------------------------------------------------ sidecar
_tmp_lock = threading.Lock()
_tmp_dir: str | None = None


def _sidecar_dir() -> str:
    global _tmp_dir
    with _tmp_lock:
        if _tmp_dir is None or not os.path.isdir(_tmp_dir):
            _tmp_dir = tempfile.mkdtemp(prefix="parquet-profiler-deletes-")
            atexit.register(shutil.rmtree, _tmp_dir, True)
        return _tmp_dir


def write_sidecar(entries: list[tuple[str, Positions]]) -> str:
    """Write ``(filename, pos, before)`` rows to a local Parquet file for DuckDB; returns its path.

    ``filename`` is the file's URL exactly as DuckDB reports it, ``before`` the
    number of deleted rows in that file before ``pos`` (used to renumber rows).
    """
    import pyarrow.parquet as pq

    names: list[str] = []
    pos = array("q")
    before = array("q")
    for url, dels in entries:
        if not dels:
            continue
        names.extend([url] * len(dels))
        pos.extend(dels)
        before.extend(range(len(dels)))
    tbl = pa.table({"filename": pa.array(names, pa.string()), "pos": pa.array(pos, pa.int64()),
                    "before": pa.array(before, pa.int64())})
    fd, path = tempfile.mkstemp(suffix=".parquet", dir=_sidecar_dir())
    os.close(fd)
    pq.write_table(tbl, path, compression="zstd")
    return path
