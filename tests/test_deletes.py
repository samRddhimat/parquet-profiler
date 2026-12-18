"""Row-level deletes: Delta Lake deletion vectors and Iceberg position / equality delete files.

The deleted rows must be hidden everywhere: the block reader, DuckDB views (filters, sorts,
exports), profiles, rules, the partition view, the personal data scan and the data diff.
"""

import json
import os
import shutil
import struct
import time
import zlib
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from parquet_profiler.core import deletes, partitions
from parquet_profiler.core.data_diff import run_diff
from parquet_profiler.core.profile import ColumnProfiler
from parquet_profiler.core.query import QueryEngine, SortKey, ViewSpec
from parquet_profiler.core.reader import ParquetReader
from parquet_profiler.core.rules import run_rules
from parquet_profiler.core.source import resolve
from parquet_profiler.core.tables import TableFormatError

FIXTURES = Path(__file__).parent / "fixtures"


def _reader_rows(src, cols):
    with ParquetReader(src, block_size=4) as r:  # tiny blocks: deletes cross block boundaries
        r.set_columns(cols)
        return [tuple(r.cell(i, c) for c in range(len(cols))) for i in range(r.num_rows)]


def _view(src, tmp_path, cols, where="", sort=()):
    """Rows of a DuckDB view, each with its row number in the table view."""
    with ParquetReader(src) as r:
        e = QueryEngine(r.source, r.all_columns, temp_root=str(tmp_path))
        try:
            res = e.run(ViewSpec(where, tuple(sort)), cols)
            tbl = pa.concat_tables([b for _, b in res.iter_blocks()]) if res.num_rows else None
            return [] if tbl is None else [tuple(row[c] for c in cols) + (row["__file_row"],) for row in tbl.to_pylist()]
        finally:
            e.close()


def _check_both(src, tmp_path, cols):
    """The reader and DuckDB agree, and DuckDB's row numbers point at the same row in the reader."""
    a = _reader_rows(src, cols)
    b = _view(src, tmp_path, cols, "1 = 1")
    assert [r[:-1] for r in b] == a  # same rows, same (file) order
    assert [r[-1] for r in b] == list(range(len(a)))  # live-row numbering
    return a


# ------------------------------------------------------------------- formats
def test_z85_and_uuid_reference():
    assert deletes.z85_decode("HelloWorld") == bytes([0x86, 0x4F, 0xD2, 0x6F, 0xB5, 0x59, 0xF7, 0x5B])
    with pytest.raises(deletes.DeleteFormatError):
        deletes.z85_decode("abc")
    dv = {"storageType": "u", "pathOrInlineDv": "ab" + "vBn[lx{q8@P<9BNH/isA"}
    assert deletes.dv_file("/t", dv, str) == "/t/ab/deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin"


def test_roaring_matches_pyroaring():
    pyroaring = pytest.importorskip("pyroaring")
    import random

    rnd = random.Random(1)
    vals = sorted(set(rnd.sample(range(300_000), 40_000)))  # bitmap containers
    vals += [400_000 + i for i in range(0, 3000, 7)]  # array container
    vals += list(range(500_000, 600_000))  # runs
    for run in (False, True):
        bm = pyroaring.BitMap(vals)
        if run:
            bm.run_optimize()
        got, end = deletes.roaring32(bm.serialize())
        assert got == vals and end == len(bm.serialize())
    big = vals + [(1 << 32) + 5, (3 << 32) + 1]
    bm64 = pyroaring.BitMap64(big)
    bm64.run_optimize()
    assert list(deletes.roaring_array(struct.pack("<i", deletes.DV_MAGIC) + bm64.serialize())) == big


def test_drop_deleted_and_counts():
    t = pa.table({"x": list(range(10, 20))})
    d = deletes.positions([12, 3, 12, 5])
    assert list(d) == [3, 5, 12]
    assert deletes.drop_deleted(t, d, 0).column("x").to_pylist() == [10, 11, 12, 14, 16, 17, 18, 19]
    assert deletes.drop_deleted(t, d, 10).column("x").to_pylist() == [10, 11, 13] + list(range(14, 20))
    assert deletes.drop_deleted(t, d, 20) is t
    assert deletes.count_between(d, 0, 6) == 2 and deletes.count_between(None, 0, 9) == 0


# ------------------------------------------------- Delta: a table written by Spark
@pytest.fixture
def spark_dv(tmp_path):
    root = tmp_path / "dv-small"
    shutil.copytree(FIXTURES / "delta-dv-small", root)
    return str(root)


def test_spark_deletion_vector(spark_dv, tmp_path):
    src = resolve(spark_dv)
    t = src.table
    assert t.deleted_rows == 2 and t.delete_files == 1
    assert t.delete_note == "2 deleted rows hidden (1 deletion vector)"
    assert [r[0] for r in _check_both(src, tmp_path, ["value"])] == list(range(1, 9))  # 0 and 9 were deleted
    assert [r[0] for r in _view(src, tmp_path, ["value"], "value >= 7")] == [7, 8]
    # version 0 is before the DELETE: all ten rows
    assert [r[0] for r in _reader_rows(resolve(spark_dv, as_of=0), ["value"])] == list(range(10))
    deltalake = pytest.importorskip("deltalake")
    try:
        theirs = deltalake.DeltaTable(spark_dv).to_pyarrow_table(engine="datafusion")
    except TypeError:  # older deltalake without engines
        pytest.skip("this deltalake can't read deletion vectors")
    assert sorted(theirs.column("value").to_pylist()) == list(range(1, 9))


def test_spark_deletion_vector_damaged(spark_dv):
    dv = next(Path(spark_dv).glob("deletion_vector_*.bin"))
    raw = bytearray(dv.read_bytes())
    raw[12] ^= 0xFF  # flip a bit inside the bitmap: the checksum catches it
    dv.write_bytes(bytes(raw))
    with pytest.raises(TableFormatError, match="checksum"):
        resolve(spark_dv)
    dv.unlink()
    with pytest.raises(TableFormatError, match="missing"):
        resolve(spark_dv)
    assert resolve(spark_dv, as_of=0).table.deleted_rows == 0  # older versions still open


# ------------------------------------------------ Delta: hand-written logs
def _bitmap(rows):
    """Delta's serialized RoaringBitmapArray: magic number, then the 64-bit portable format."""
    pyroaring = pytest.importorskip("pyroaring")
    bm = pyroaring.BitMap64(rows)
    bm.run_optimize()
    return struct.pack("<i", deletes.DV_MAGIC) + bm.serialize()


def _z85(data: bytes) -> str:
    data += b"\0" * (-len(data) % 4)
    out = []
    for i in range(0, len(data), 4):
        v = int.from_bytes(data[i:i + 4], "big")
        chunk = []
        for _ in range(5):
            v, r = divmod(v, 85)
            chunk.append(deletes._Z85[r])
        out.append("".join(reversed(chunk)))
    return "".join(out)


def _dv_on_disk(root: Path, rows, prefix="", offset_pad=0):
    """Write a deletion vector file the way Delta does; return its descriptor."""
    import uuid

    u = uuid.uuid4()
    bitmap = _bitmap(rows)
    folder = root / prefix if prefix else root
    folder.mkdir(parents=True, exist_ok=True)
    body = struct.pack(">i", len(bitmap)) + bitmap + struct.pack(">I", zlib.crc32(bitmap) & 0xFFFFFFFF)
    (folder / f"deletion_vector_{u}.bin").write_bytes(b"\x01" + b"\0" * offset_pad + body)
    return {"storageType": "u", "pathOrInlineDv": prefix + _z85(u.bytes), "offset": 1 + offset_pad,
            "sizeInBytes": len(bitmap), "cardinality": len(set(rows))}


def _commit(log, v, *actions):
    log.mkdir(parents=True, exist_ok=True)
    (log / f"{v:020d}.json").write_text("\n".join(json.dumps(a) for a in actions) + "\n")


PROTOCOL = {"protocol": {"minReaderVersion": 3, "minWriterVersion": 7, "readerFeatures": ["deletionVectors"],
                         "writerFeatures": ["deletionVectors"]}}


def _meta(parts=()):
    fields = [{"name": "id", "type": "long", "nullable": True, "metadata": {}},
              {"name": "email", "type": "string", "nullable": True, "metadata": {}},
              {"name": "region", "type": "string", "nullable": True, "metadata": {}}]
    return {"metaData": {"id": "x", "format": {"provider": "parquet", "options": {}},
                         "schemaString": json.dumps({"type": "struct", "fields": fields}),
                         "partitionColumns": list(parts), "configuration": {"delta.enableDeletionVectors": "true"}}}


def _add(path, rows, pv=None, dv=None):
    a = {"path": path, "partitionValues": pv or {}, "size": 1, "modificationTime": 1_700_000_000_000,
         "dataChange": True, "stats": json.dumps({"numRecords": rows})}
    if dv:
        a["deletionVector"] = dv
    return {"add": a}


@pytest.fixture
def dv_table(tmp_path):
    """Two files of 25 rows (row groups of 10), deletes in three storage types."""
    root = tmp_path / "dvt"
    root.mkdir()
    for n, (name, start) in enumerate((("a.parquet", 0), ("b.parquet", 100))):
        ids = list(range(start, start + 25))
        pq.write_table(pa.table({"id": ids, "email": [f"user{i}@example.com" for i in ids],
                                 "region": ["eu" if i % 2 else "us" for i in ids]}), root / name, row_group_size=10)
    log = root / "_delta_log"
    _commit(log, 0, {"commitInfo": {"timestamp": 1_700_000_000_000, "operation": "WRITE"}}, PROTOCOL, _meta(),
            _add("a.parquet", 25), _add("b.parquet", 25))
    # v1: delete rows 0, 9, 10 (a row-group boundary) and 24 of a.parquet, on disk with a folder prefix
    dv1 = _dv_on_disk(root, [0, 9, 10, 24], prefix="xy", offset_pad=7)
    _commit(log, 1, {"commitInfo": {"timestamp": 1_700_000_100_000, "operation": "DELETE"}},
            {"remove": {"path": "a.parquet", "dataChange": True}}, _add("a.parquet", 25, dv=dv1))
    # v2: b.parquet gets an inline vector; a.parquet's vector grows (add listed BEFORE its remove)
    inline = _bitmap(list(range(10, 20)))
    dv_b = {"storageType": "i", "pathOrInlineDv": _z85(inline), "sizeInBytes": len(inline), "cardinality": 10}
    dv2 = _dv_on_disk(root, [0, 1, 9, 10, 24])
    _commit(log, 2, {"commitInfo": {"timestamp": 1_700_000_200_000, "operation": "DELETE"}},
            _add("a.parquet", 25, dv=dv2), {"remove": {"path": "a.parquet", "dataChange": True, "deletionVector": dv1}},
            {"remove": {"path": "b.parquet", "dataChange": True}}, _add("b.parquet", 25, dv=dv_b))
    return root


def test_delta_vectors_on_disk_and_inline(dv_table, tmp_path):
    a = [i for i in range(25)]
    b = [i for i in range(100, 125)]
    v1 = resolve(str(dv_table), as_of=1)
    assert v1.table.deleted_rows == 4
    assert [r[0] for r in _check_both(v1, tmp_path, ["id"])] == [i for i in a if i not in (0, 9, 10, 24)] + b
    v2 = resolve(str(dv_table))
    assert v2.table.deleted_rows == 15 and v2.table.delete_files == 2
    want = [i for i in a if i not in (0, 1, 9, 10, 24)] + [i for i in b if not 110 <= i < 120]
    assert [r[0] for r in _check_both(v2, tmp_path, ["id", "region"])] == want
    # filters and sorts see live rows only; row numbers still match the table view
    view = _view(v2, tmp_path, ["id"], "id BETWEEN 8 AND 12 OR id >= 119", [SortKey("id", False)])
    assert [r[0] for r in view] == [124, 123, 122, 121, 120, 12, 11, 8]
    assert [r[1] for r in view] == [want.index(r[0]) for r in view]


def test_delta_vectors_everywhere_else(dv_table, tmp_path):
    src = resolve(str(dv_table))
    with ParquetReader(src) as r:
        assert r.num_rows == 35 and r.deleted_rows == 15
        assert r.row_group_rows == [7, 9, 4, 10, 0, 5]  # a: 10-3, 10-1, 5-1; b: 10, 10-10, 5
        # partition view counts live rows
        rep = partitions.analyze(r)
        assert sum(p.rows for p in rep.partitions) == 35
        # deep profile: footers would count 50 rows, so they are not used
        prof = ColumnProfiler(r.source, metadata=r.metadata)
        try:
            p = prof.profile("id", pa.int64())
            assert p.metrics["Rows"] == 35 and not p.from_footer
            assert prof.profile("id", pa.int64(), where="id >= 100").metrics["Rows"] == 15
            # per-row-group scan uses the same live-row numbering as the table
            res = prof.row_group_stats('"id"', list(r.row_group_offsets[:-1]), r.num_rows)
            assert [g["Rows"] for g in res] == [7, 9, 4, 10, 0, 5]
            assert res[3]["Min"] == 100 and res[5]["Min"] == 120
        finally:
            prof.close()
        # personal data scan samples live rows only
        from parquet_profiler.core import pii, rules

        sample = pii.sample_rows(r, 1000, ["id"])
        assert sorted(sample.column("id").to_pylist()) == sorted(
            [i for i in range(25) if i not in (0, 1, 9, 10, 24)] + [i for i in range(100, 125) if not 110 <= i < 120])
        assert rules.file_schemas(r)  # unchanged
    # rows are counted per file: 20 and 15 live rows (25 each on disk)
    report = run_rules(str(dv_table), "rows >= 15\nunique id\nnot_null email")
    assert report.ok, [(x.rule.text, x.status, x.message) for x in report.results]
    assert [x.message for x in report.results if x.rule.kind == "rows"][:3] == [
        "20 rows", "15 rows", "35 rows in total; 0 file(s) outside the limit"]
    # diff of two versions: v1 -> v2 removed exactly the newly deleted rows
    diff = run_diff(str(dv_table), str(dv_table), ["id"], as_of_a=1, as_of_b=2)
    try:
        assert (diff.added, diff.removed, diff.changed) == (0, 11, 0)
    finally:
        diff.close()


def test_delta_vector_export(dv_table, tmp_path):
    src = resolve(str(dv_table))
    with ParquetReader(src) as r:
        e = QueryEngine(r.source, r.all_columns, temp_root=str(tmp_path))
        try:
            out = tmp_path / "out.parquet"
            assert e.export(str(out), "parquet", ["id"]) == 35
            assert pq.read_table(out).column("id").to_pylist() == [x[0] for x in _reader_rows(src, ["id"])]
        finally:
            e.close()


def test_delta_vectors_with_partitions(tmp_path):
    root = tmp_path / "pt"
    (root / "region=eu").mkdir(parents=True)
    pq.write_table(pa.table({"id": [1, 2, 3, 4], "email": ["a", "b", "c", "d"]}), root / "region=eu" / "p.parquet")
    pq.write_table(pa.table({"id": [5, 6], "email": ["e", "f"]}), root / "us.parquet")
    inline = _bitmap([1, 3])
    _commit(root / "_delta_log", 0, PROTOCOL, _meta(["region"]),
            _add("region=eu/p.parquet", 4, {"region": "eu"},
                 {"storageType": "i", "pathOrInlineDv": _z85(inline), "sizeInBytes": len(inline), "cardinality": 2}),
            _add("us.parquet", 2, {"region": "us"}))
    src = resolve(str(root))
    rows = _check_both(src, tmp_path, ["id", "region"])
    assert rows == [(1, "eu"), (3, "eu"), (5, "us"), (6, "us")]
    assert [r[:2] for r in _view(src, tmp_path, ["id", "region"], "region = 'eu'")] == [(1, "eu"), (3, "eu")]


def test_delta_vector_cardinality_mismatch(tmp_path):
    root = tmp_path / "bad"
    root.mkdir()
    pq.write_table(pa.table({"id": [1, 2, 3]}), root / "f.parquet")
    inline = _bitmap([0])
    _commit(root / "_delta_log", 0, PROTOCOL, _meta(),
            _add("f.parquet", 3, dv={"storageType": "i", "pathOrInlineDv": _z85(inline), "cardinality": 2}))
    with pytest.raises(TableFormatError, match="says 2"):
        resolve(str(root))


def test_delta_vectors_on_minio(dv_table, tmp_path, minio_bucket):
    import s3fs

    opts, bucket = minio_bucket
    fs = s3fs.S3FileSystem(skip_instance_cache=True, **opts)
    fs.put(str(dv_table), f"{bucket}/dv/t", recursive=True)
    src = resolve(f"s3://{bucket}/dv/t", opts)
    assert src.table.deleted_rows == 15
    assert len(_check_both(src, tmp_path, ["id"])) == 35


# ---------------------------------------------- Iceberg: delete files added to a pyiceberg table
def _iceberg():
    pytest.importorskip("pyiceberg_core")
    pytest.importorskip("fastavro")
    from pyiceberg.catalog.sql import SqlCatalog
    from pyiceberg.manifest import (DataFile, FileFormat, ManifestContent, ManifestEntry, ManifestEntryStatus,
                                    ManifestWriterV2, write_manifest_list)
    from pyiceberg.table.snapshots import Operation, Snapshot, Summary
    from pyiceberg.table.update import AddSnapshotUpdate, SetSnapshotRefUpdate
    from pyiceberg.typedef import Record

    class DeleteManifestWriter(ManifestWriterV2):
        def content(self):
            return ManifestContent.DELETES

        @property
        def _meta(self):
            return {**super()._meta, "content": "deletes"}

    def add_deletes(table, files):
        """Commit a snapshot that adds delete files: ``(content, path, rows, partition, equality_ids)``.

        pyiceberg itself only writes copy-on-write deletes, so the snapshot is put
        together by hand, the way Spark or Flink would write it (merge-on-read).
        """
        md = table.metadata
        parent = md.current_snapshot()
        sid = time.time_ns() // 1000 + len(md.snapshots)
        seq = md.last_sequence_number + 1
        base = md.location.rstrip("/") + "/metadata"
        with DeleteManifestWriter(table.spec(), table.schema(), table.io.new_output(f"{base}/del-{sid}.avro"),
                                  sid, "deflate") as w:
            for content, path, n, part, eq in files:
                df = DataFile.from_args(content=content, file_path=path, file_format=FileFormat.PARQUET,
                                        partition=part or Record(), record_count=n,
                                        file_size_in_bytes=os.path.getsize(path.replace("file://", "")),
                                        equality_ids=eq)
                df.spec_id = table.spec().spec_id
                w.add(ManifestEntry.from_args(status=ManifestEntryStatus.ADDED, snapshot_id=sid, data_file=df))
        mf = w.to_manifest_file()
        ml = f"{base}/snap-{sid}-deletes.avro"
        with write_manifest_list(2, table.io.new_output(ml), sid, parent.snapshot_id, seq, "deflate") as lw:
            lw.add_manifests(parent.manifests(table.io) + [mf])
        snap = Snapshot(snapshot_id=sid, parent_snapshot_id=parent.snapshot_id, sequence_number=seq,
                        timestamp_ms=int(time.time() * 1000), manifest_list=ml, summary=Summary(Operation.DELETE),
                        schema_id=md.current_schema_id)
        with table.transaction() as tx:
            tx._apply((AddSnapshotUpdate(snapshot=snap),
                       SetSnapshotRefUpdate(snapshot_id=sid, parent_snapshot_id=parent.snapshot_id,
                                            ref_name="main", type="branch")))
        return table.refresh()

    return SqlCatalog, add_deletes, Record


def _root(t):
    return t.metadata.location.replace("file://", "")


def test_iceberg_position_and_equality_deletes(tmp_path):
    SqlCatalog, add_deletes, _ = _iceberg()
    from pyiceberg.manifest import DataFileContent

    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/cat.db", warehouse=f"file://{tmp_path}/wh")
    cat.create_namespace("db")
    schema = pa.schema([("id", pa.int64()), ("name", pa.string())])
    t = cat.create_table("db.people", schema=schema)
    t.append(pa.table({"id": pa.array(range(10), pa.int64()), "name": [f"n{i}" for i in range(10)]}))
    t.append(pa.table({"id": pa.array([10, 11], pa.int64()), "name": ["n10", None]}))
    data = sorted(f.file.file_path for f in t.scan().plan_files())
    first = next(p for p in data if pq.read_table(p.replace("file://", "")).num_rows == 10)
    pos = tmp_path / "pos.parquet"
    pq.write_table(pa.table({"file_path": [first, first, "file:///elsewhere/x.parquet"],
                             "pos": pa.array([1, 5, 0], pa.int64())}), pos)
    eq = tmp_path / "eq.parquet"
    pq.write_table(pa.table({"name": pa.array(["n7", None], pa.string())}), eq)  # null matches null
    t = add_deletes(t, [(DataFileContent.POSITION_DELETES, f"file://{pos}", 3, None, None),
                        (DataFileContent.EQUALITY_DELETES, f"file://{eq}", 2, None, [2])])
    # written after the equality delete: "n7" here must survive
    t.append(pa.table({"id": pa.array([12], pa.int64()), "name": ["n7"]}))

    src = resolve(_root(t))
    assert src.table.deleted_rows == 4 and src.table.delete_files == 2
    assert src.table.delete_note == "4 deleted rows hidden (2 delete files)"
    rows = _check_both(src, tmp_path, ["id", "name"])
    assert sorted(r[0] for r in rows) == [0, 2, 3, 4, 6, 8, 9, 10, 12]
    assert [r[0] for r in _view(src, tmp_path, ["id"], "name = 'n7'")] == [12]
    # the snapshot before the deletes shows every row
    before = [s.id for s in src.table.history][2]
    assert resolve(_root(t), as_of=before).table.deleted_rows == 0


def test_iceberg_position_deletes_match_pyiceberg(tmp_path):
    SqlCatalog, add_deletes, _ = _iceberg()
    from pyiceberg.manifest import DataFileContent

    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/cat.db", warehouse=f"file://{tmp_path}/wh")
    cat.create_namespace("db")
    t = cat.create_table("db.n", schema=pa.schema([("id", pa.int64())]))
    t.append(pa.table({"id": pa.array(range(1000), pa.int64())}))
    path = next(iter(t.scan().plan_files())).file.file_path
    pos = tmp_path / "pos.parquet"
    pq.write_table(pa.table({"file_path": [path] * 300, "pos": pa.array(range(0, 900, 3), pa.int64())}), pos)
    t = add_deletes(t, [(DataFileContent.POSITION_DELETES, f"file://{pos}", 300, None, None)])
    theirs = sorted(t.scan().to_arrow().column("id").to_pylist())
    src = resolve(_root(t))
    assert [r[0] for r in _check_both(src, tmp_path, ["id"])] == theirs and len(theirs) == 700


def test_iceberg_equality_deletes_respect_partitions(tmp_path):
    SqlCatalog, add_deletes, Record = _iceberg()
    from pyiceberg.manifest import DataFileContent

    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/cat.db", warehouse=f"file://{tmp_path}/wh")
    cat.create_namespace("db")
    t = cat.create_table("db.c", schema=pa.schema([("id", pa.int64()), ("city", pa.string())]))
    with t.update_spec() as u:
        u.add_identity("city")
    t.append(pa.table({"id": pa.array([1, 2, 1, 2], pa.int64()), "city": ["pune", "pune", "goa", "goa"]}))
    eq = tmp_path / "eq-pune.parquet"
    pq.write_table(pa.table({"id": pa.array([1], pa.int64())}), eq)
    t = add_deletes(t, [(DataFileContent.EQUALITY_DELETES, f"file://{eq}", 1, Record("pune"), [1])])
    src = resolve(_root(t))
    assert sorted(_reader_rows(src, ["id", "city"])) == [(1, "goa"), (2, "goa"), (2, "pune")]
    with ParquetReader(src) as r:
        rep = partitions.analyze(r)
        assert {p.values["city"]: p.rows for p in rep.partitions} == {"goa": 2, "pune": 1}


def test_iceberg_puffin_deletion_vectors_refused(tmp_path, monkeypatch):
    from parquet_profiler.core import tables

    entries = [{"content": 1, "df": {"file_format": "PUFFIN", "file_path": "x.puffin"}, "seq": 2, "spec": 0}]
    with pytest.raises(TableFormatError, match="Puffin"):
        tables._apply_iceberg_deletes(None, {}, [], {}, entries)
