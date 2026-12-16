"""Schema drift across the files of a folder (footers only)."""

import os

import fsspec
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from parquet_profiler.core import drift
from parquet_profiler.core.drift import BREAKING, ORDER_MTIME, SAFE, FileSchema, analyze, format_text, scan
from parquet_profiler.core.reader import ParquetReader, SchemaMismatchError
from parquet_profiler.core.source import resolve


def _write(path, schema, mtime=None):
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({f.name: pa.array([], f.type) for f in schema}, schema=schema), path)
    if mtime is not None:
        os.utime(path, (mtime, mtime))


V1 = pa.schema([pa.field("id", pa.int32(), False), pa.field("name", pa.string()), pa.field("price", pa.float64())])
V2 = pa.schema([pa.field("id", pa.int64(), False), pa.field("name", pa.string()), pa.field("price", pa.float64()),
                pa.field("country", pa.string())])  # widened id, added nullable column
V3 = pa.schema([pa.field("id", pa.int64(), False), pa.field("full_name", pa.string()),
                pa.field("price", pa.float32()), pa.field("country", pa.string(), False)])
# V3: name -> full_name (rename), price narrowed, country tightened


@pytest.fixture
def drifting(tmp_path):
    root = tmp_path / "orders"
    _write(root / "day=1" / "part-0.parquet", V1, mtime=1_700_000_300)
    _write(root / "day=2" / "part-0.parquet", V1, mtime=1_700_000_100)
    _write(root / "day=3" / "part-0.parquet", V2, mtime=1_700_000_200)
    _write(root / "day=4" / "part-0.parquet", V3, mtime=1_700_000_400)
    return root


def _by(report, col):
    return [c for c in report.changes if c.column == col]


def test_scan_pins_each_change_to_its_file(drifting):
    r = scan(str(drifting))
    assert len(r.files) == 4 and r.num_versions == 3 and not r.consistent
    assert [f.version for f in r.files] == [1, 1, 2, 3]
    (id_change,) = _by(r, "id")
    assert (id_change.kind, id_change.verdict) == ("type widened", SAFE)
    assert id_change.path.endswith("day=3/part-0.parquet") and id_change.previous_path.endswith("day=2/part-0.parquet")
    (added,) = _by(r, "country")[:1]
    assert (added.kind, added.verdict) == ("column added", SAFE)
    kinds = {(c.column, c.kind, c.verdict) for c in r.changes if c.file_index == 3}
    assert kinds == {
        ("name", "possible rename", BREAKING),
        ("price", "type narrowed", BREAKING),
        ("country", "now NOT NULL", BREAKING),
    }
    assert "3 schema versions: 3 breaking change(s), 2 safe change(s)" in r.summary()
    text = format_text(r, only_breaking=True)
    assert "possible rename" in text and "type widened" not in text and "v3: 1 file(s)" in text


def test_order_by_modified_time(drifting):
    r = scan(str(drifting), order=ORDER_MTIME)
    # mtime order: day=2 (V1), day=3 (V2), day=1 (V1), day=4 (V3)
    assert [f.path.split("/")[-2] for f in r.files] == ["day=2", "day=3", "day=1", "day=4"]
    assert all(f.mtime is not None for f in r.files)
    back = [c for c in r.changes if c.path.endswith("day=1/part-0.parquet")]
    # going back to V1 undoes V2: the narrowed id and the dropped column are breaking there
    assert {(c.column, c.kind) for c in back} == {("id", "type narrowed"), ("country", "column dropped")}


def test_consistent_folder(tmp_path):
    for i in range(3):
        _write(tmp_path / "ok" / f"p{i}.parquet", V1)
    r = scan(str(tmp_path / "ok"))
    assert r.consistent and r.changes == [] and r.summary() == "All 3 files have the same schema."


def test_single_file_is_rejected(tmp_path):
    _write(tmp_path / "one.parquet", V1)
    with pytest.raises(ValueError, match="single file"):
        scan(str(tmp_path / "one.parquet"))


def test_classification_rules():
    def changes(a, b):
        return {(c.column, c.kind, c.verdict) for c in
                analyze([FileSchema("a", pa.schema(a)), FileSchema("b", pa.schema(b))]).changes}

    assert changes([("x", pa.int64())], [("x", pa.int64()), pa.field("y", pa.int8(), False)]) == {
        ("y", "required column added", BREAKING)}
    assert changes([("x", pa.int64()), ("y", pa.int8())], [("x", pa.int64())]) == {("y", "column dropped", BREAKING)}
    assert changes([("x", pa.int64())], [("x", pa.string())]) == {("x", "type changed", BREAKING)}
    assert changes([pa.field("x", pa.int64(), False)], [("x", pa.int64())]) == {("x", "now nullable", SAFE)}
    # a whole new struct is one change; a new member inside an existing struct is its own change
    s1 = pa.struct([("city", pa.string())])
    s2 = pa.struct([("city", pa.string()), ("zip", pa.string())])
    assert changes([("x", pa.int64())], [("x", pa.int64()), ("addr", s2)]) == {("addr", "column added", SAFE)}
    assert changes([("addr", s1)], [("addr", s2)]) == {("addr.zip", "column added", SAFE)}
    # rename only pairs columns of the same type
    assert changes([("a", pa.int64())], [("b", pa.string())]) == {
        ("a", "column dropped", BREAKING), ("b", "column added", SAFE)}


def test_reader_counts_versions_and_flags_unreadable_mix(drifting, tmp_path):
    (drifting / "day=4" / "part-0.parquet").unlink()  # V1 + V2 combine fine
    with ParquetReader(resolve(str(drifting))) as r:
        assert r.schema_versions == 2
        rep = drift.from_reader(r)
        assert {c.kind for c in rep.changes} == {"type widened", "column added"}
    bad = tmp_path / "bad"
    _write(bad / "a.parquet", pa.schema([("x", pa.int64())]))
    _write(bad / "b.parquet", pa.schema([("x", pa.string())]))
    with pytest.raises(SchemaMismatchError, match="Schema drift report"):
        ParquetReader(resolve(str(bad)))
    assert scan(str(bad)).breaking[0].kind == "type changed"  # the report still works


def test_drift_on_object_store(drifting):
    fs = fsspec.filesystem("memory")
    for p in drifting.rglob("*.parquet"):
        fs.pipe(f"/lake/orders/{p.relative_to(drifting).as_posix()}", p.read_bytes())
    try:
        r = scan("memory://lake/orders", order=ORDER_MTIME)
        assert r.num_versions == 3 and all(f.mtime for f in r.files)
    finally:
        fs.rm("/lake", recursive=True)


def test_drift_on_minio(minio_bucket):
    opts, bucket = minio_bucket
    r = scan(f"s3://{bucket}/sales/", opts, order=ORDER_MTIME)
    assert len(r.files) == 2 and r.consistent and all(f.mtime for f in r.files)
