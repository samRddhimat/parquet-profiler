"""Delta Lake and Iceberg tables: snapshots, time travel, partitions, refusals."""

import json
from datetime import datetime, timedelta, timezone

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from parquet_profiler.core import partitions
from parquet_profiler.core.query import QueryEngine, SortKey, ViewSpec
from parquet_profiler.core.reader import ParquetReader
from parquet_profiler.core.source import resolve
from parquet_profiler.core.tables import DELTA, ICEBERG, TableFormatError, parse_as_of


def _rows(src, tmp_path, cols=None):
    """Rows through the block reader and through DuckDB: both must agree."""
    with ParquetReader(src) as r:
        cols = cols or r.all_columns
        r.set_columns(cols)
        a = sorted(tuple(r.cell(i, c) for c in range(len(cols))) for i in range(r.num_rows))
        e = QueryEngine(r.source, r.all_columns, temp_root=str(tmp_path))
        try:
            res = e.run(ViewSpec("1 = 1", (SortKey(cols[0]),)), cols)
            b = sorted(tuple(res.cell(i, c) for c in range(len(cols))) for i in range(res.num_rows))
        finally:
            e.close()
    assert a == b
    return a


# ------------------------------------------------------------------- Delta (written by delta-rs)
@pytest.fixture(scope="module")
def delta_table(tmp_path_factory):
    deltalake = pytest.importorskip("deltalake")
    path = str(tmp_path_factory.mktemp("delta") / "orders")
    w = deltalake.write_deltalake
    w(path, pa.table({"id": [1, 2, 3], "region": ["eu", "us", "eu"], "amount": [10.0, 20.0, 30.0]}),
      partition_by=["region"])  # v0
    w(path, pa.table({"id": [4], "region": ["in"], "amount": [40.0]}), mode="append", partition_by=["region"])  # v1
    dt = deltalake.DeltaTable(path)
    dt.delete("id = 2")  # v2
    dt.create_checkpoint()
    w(path, pa.table({"id": [5], "region": ["us"], "amount": [50.0]}), mode="append", partition_by=["region"])  # v3
    return path


def test_delta_latest_and_history(delta_table, tmp_path):
    src = resolve(delta_table)
    t = src.table
    assert t.format == DELTA and t.snapshot.id == 3 and t.snapshot.current
    assert [s.id for s in t.history] == [3, 2, 1, 0]
    assert t.history[1].operation == "DELETE" and "where id = 2" in t.history[1].summary
    assert src.partitions == {"region": "VARCHAR"}
    rows = _rows(src, tmp_path, ["id", "amount", "region"])  # partition columns come last
    assert rows == [(1, 10.0, "eu"), (3, 30.0, "eu"), (4, 40.0, "in"), (5, 50.0, "us")]


@pytest.mark.parametrize("version,ids", [(0, [1, 2, 3]), (1, [1, 2, 3, 4]), (2, [1, 3, 4]), (3, [1, 3, 4, 5])])
def test_delta_time_travel(delta_table, tmp_path, version, ids):
    src = resolve(delta_table, as_of=version)
    assert src.table.snapshot.id == version and src.table.snapshot.current == (version == 3)
    assert [r[0] for r in _rows(src, tmp_path, ["id", "region"])] == ids


def test_delta_as_of_time_and_errors(delta_table):
    src = resolve(delta_table, as_of=datetime.now(timezone.utc) + timedelta(days=1))
    assert src.table.snapshot.id == 3
    with pytest.raises(TableFormatError, match="as old as"):
        resolve(delta_table, as_of="2000-01-01")
    with pytest.raises(TableFormatError, match="doesn't exist"):
        resolve(delta_table, as_of=99)


def test_delta_partition_view_and_filter(delta_table, tmp_path):
    with ParquetReader(resolve(delta_table)) as r:
        rep = partitions.analyze(r)
        assert rep.keys == ["region"]
        assert {p.values["region"]: p.rows for p in rep.partitions} == {"eu": 2, "in": 1, "us": 1}
        p_eu = next(p for p in rep.partitions if p.values["region"] == "eu")
        e = QueryEngine(r.source, r.all_columns, temp_root=str(tmp_path))
        try:
            res = e.run(ViewSpec(p_eu.where(set(r.all_columns))), ["id"])
            assert res.num_rows == 2
        finally:
            e.close()


# ---------------------------------------------- Delta (hand-written logs, for what delta-rs won't write)
def _commit(log, v, *actions):
    log.mkdir(parents=True, exist_ok=True)
    (log / f"{v:020d}.json").write_text("\n".join(json.dumps(a) for a in actions) + "\n")


def _meta(config=None, parts=()):
    schema = {"type": "struct", "fields": [{"name": "id", "type": "long", "nullable": True, "metadata": {}},
                                           {"name": "day", "type": "date", "nullable": True, "metadata": {}}]}
    return {"metaData": {"id": "x", "format": {"provider": "parquet", "options": {}},
                         "schemaString": json.dumps(schema), "partitionColumns": list(parts),
                         "configuration": config or {}}}


def _add(path, pv=None, **extra):
    return {"add": {"path": path, "partitionValues": pv or {}, "size": 1, "modificationTime": 1_700_000_000_000,
                    "dataChange": True, **extra}}


@pytest.fixture
def hand_delta(tmp_path):
    root = tmp_path / "t"
    # data files NOT in key=value folders: partition values must come from the log
    (root / "a").mkdir(parents=True)
    pq.write_table(pa.table({"id": [1, 2]}), root / "a" / "f1.parquet")
    pq.write_table(pa.table({"id": [3]}), root / "a" / "f 2.parquet")
    _commit(root / "_delta_log", 0, {"commitInfo": {"timestamp": 1_700_000_000_000, "operation": "WRITE"}},
            {"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}, _meta(parts=["day"]),
            _add("a/f1.parquet", {"day": "2024-01-05"}), _add("a/f%202.parquet", {"day": None}))
    return root


def test_delta_partition_values_from_log(hand_delta, tmp_path):
    src = resolve(str(hand_delta))
    assert src.partitions == {"day": "DATE"}
    rows = _rows(src, tmp_path, ["id", "day"])
    assert rows == [(1, datetime(2024, 1, 5).date()), (2, datetime(2024, 1, 5).date()), (3, None)]
    with ParquetReader(src) as r:
        assert r.column_type("day") == pa.date32()


def test_delta_refuses_what_it_cannot_read(hand_delta):
    log = hand_delta / "_delta_log"
    _commit(log, 1, _add("a/f1.parquet", {"day": "2024-01-05"},
                         deletionVector={"storageType": "u", "pathOrInlineDv": "x", "sizeInBytes": 1,
                                         "cardinality": 1}))
    with pytest.raises(TableFormatError, match="Deletion vectors of version 1 can't be read"):
        resolve(str(hand_delta))  # a broken deletion vector reference is refused, not ignored
    assert resolve(str(hand_delta), as_of=0).table.snapshot.id == 0  # the older version still opens
    _commit(log, 2, _meta({"delta.columnMapping.mode": "name"}, ["day"]))
    with pytest.raises(TableFormatError, match="column mapping"):
        resolve(str(hand_delta), as_of=2)
    _commit(log, 3, {"protocol": {"minReaderVersion": 3, "minWriterVersion": 7, "readerFeatures": ["variantType"]}})
    with pytest.raises(TableFormatError, match="variantType"):
        resolve(str(hand_delta), as_of=3)


def test_delta_cleaned_log(hand_delta):
    (hand_delta / "_delta_log" / f"{0:020d}.json").rename(hand_delta / "_delta_log" / "old.json")
    _commit(hand_delta / "_delta_log", 1, _add("a/f1.parquet", {"day": "2024-01-05"}))
    with pytest.raises(TableFormatError, match="cleaned up"):
        resolve(str(hand_delta))


def test_as_of_parsing():
    assert parse_as_of("12") == 12 and parse_as_of(None) is None
    assert parse_as_of("2026-12-01T10:00+00:00") == datetime(2026, 12, 1, 10, tzinfo=timezone.utc)
    assert parse_as_of("2026-12-01").tzinfo is not None  # local time
    with pytest.raises(ValueError):
        parse_as_of("yesterday")


def test_as_of_on_plain_folder_is_an_error(tmp_path):
    (tmp_path / "f").mkdir()
    pq.write_table(pa.table({"x": [1]}), tmp_path / "f" / "a.parquet")
    with pytest.raises(ValueError, match="not a Delta Lake or Iceberg"):
        resolve(str(tmp_path / "f"), as_of=1)


# ------------------------------------------------------------------- Iceberg (written by pyiceberg)
def _iceberg_catalog(tmp_path, **props):
    pytest.importorskip("pyiceberg_core")
    pytest.importorskip("fastavro")
    sql = pytest.importorskip("pyiceberg.catalog.sql")
    return sql.SqlCatalog("t", uri=f"sqlite:///{tmp_path}/cat.db", **props)


@pytest.fixture(scope="module")
def iceberg_table(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("ice")
    cat = _iceberg_catalog(tmp, warehouse=f"file://{tmp}/wh")
    from pyiceberg.transforms import DayTransform

    cat.create_namespace("db")
    first = pa.table({"id": pa.array([1, 2, 3], pa.int64()),
                      "ts": pa.array([1_700_000_000_000_000, 1_700_090_000_000_000, 1_700_200_000_000_000],
                                     pa.timestamp("us")),
                      "city": ["a", "b", "a"]})
    t = cat.create_table("db.events", schema=first.schema)
    with t.update_spec() as u:
        u.add_field("ts", DayTransform(), "ts_day")
        u.add_identity("city")
    t.append(first)
    t.append(pa.table({"id": pa.array([4], pa.int64()), "ts": pa.array([1_700_300_000_000_000], pa.timestamp("us")),
                       "city": ["c"]}))
    t.delete("id = 2")  # copy-on-write: rewrites the file, no delete files
    return t.metadata_location.replace("file://", "").rsplit("/metadata/", 1)[0], [s.snapshot_id for s in t.metadata.snapshots]


def test_iceberg_latest_history_and_time_travel(iceberg_table, tmp_path):
    root, snaps = iceberg_table
    src = resolve(root)
    t = src.table
    assert t.format == ICEBERG and t.snapshot.id == snaps[-1] and t.snapshot.current
    assert [s.id for s in t.history] == list(reversed(snaps))
    assert [s.operation for s in t.history] == ["delete", "append", "append"]
    assert [r[0] for r in _rows(src, tmp_path, ["id", "city"])] == [1, 3, 4]
    assert [r[0] for r in _rows(resolve(root, as_of=snaps[0]), tmp_path, ["id"])] == [1, 2, 3]
    assert [r[0] for r in _rows(resolve(root, as_of=snaps[1]), tmp_path, ["id"])] == [1, 2, 3, 4]
    # pointing at one metadata file opens the table as that file describes it
    import glob

    first_meta = sorted(glob.glob(f"{root}/metadata/00000-*.metadata.json"))[0]
    with pytest.raises(FileNotFoundError, match="no data files"):
        resolve(first_meta)  # written before the first append
    latest_meta = sorted(glob.glob(f"{root}/metadata/*.metadata.json"))[-1]
    assert resolve(latest_meta).table.snapshot.id == snaps[-1]


def test_iceberg_partition_labels(iceberg_table):
    root, _ = iceberg_table
    with ParquetReader(resolve(root)) as r:
        rep = partitions.analyze(r)
        assert rep.keys == ["ts_day", "city"]
        assert [(p.values["ts_day"], p.values["city"]) for p in rep.partitions] == [
            ("2023-11-14", "a"), ("2023-11-17", "a"), ("2023-11-18", "c")]
        assert rep.partitions[0].where(set(r.all_columns)) is None  # ts_day is not a column


def test_iceberg_on_minio(tmp_path, s3_endpoint, minio_bucket):
    """An Iceberg table written straight to the S3/MinIO bucket, read back through a connection's options."""
    opts, bucket = minio_bucket
    endpoint, ak, sk = s3_endpoint
    cat = _iceberg_catalog(tmp_path, warehouse=f"s3://{bucket}/ice", **{
        "s3.endpoint": f"http://{endpoint}", "s3.access-key-id": ak, "s3.secret-access-key": sk,
        "s3.region": "us-east-1", "s3.force-virtual-addressing": "false", "py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"})
    cat.create_namespace("db")
    t = cat.create_table("db.m", schema=pa.schema([("id", pa.int64())]))
    t.append(pa.table({"id": pa.array([1, 2], pa.int64())}))
    t.append(pa.table({"id": pa.array([3], pa.int64())}))
    src = resolve(f"s3://{bucket}/ice/db/m", opts)
    assert src.table.format == ICEBERG and len(src.table.history) == 2
    assert [r[0] for r in _rows(src, tmp_path, ["id"])] == [1, 2, 3]


def test_delta_on_minio(delta_table, tmp_path, minio_bucket):
    import s3fs

    opts, bucket = minio_bucket
    fs = s3fs.S3FileSystem(skip_instance_cache=True, **opts)
    fs.put(delta_table, f"{bucket}/delta/orders", recursive=True)
    src = resolve(f"s3://{bucket}/delta/orders", opts, as_of=2)
    assert src.table.snapshot.id == 2
    assert [r[0] for r in _rows(src, tmp_path, ["id", "region"])] == [1, 3, 4]
