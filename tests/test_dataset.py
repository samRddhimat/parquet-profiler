"""Folders and globs opened as one table (hive-style partitioned datasets)."""

import fsspec
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from parquet_profiler.core.profile import ColumnProfiler
from parquet_profiler.core.query import QueryEngine, SortKey, ViewSpec
from parquet_profiler.core.reader import ParquetReader
from parquet_profiler.core.rowgroups import row_group_infos
from parquet_profiler.core.source import HIVE_NULL, hive_null_supported, hive_pairs, infer_partitions, resolve

NULL_REGION = None if hive_null_supported() else HIVE_NULL  # DuckDB < 2.0 keeps the folder text
from parquet_profiler.core.stats import file_summary, footer_column_stats


def _write(path, ids, extra=None, int32=False, row_group_size=None):
    cols = {"id": pa.array(ids, pa.int32() if int32 else pa.int64()),
            "amount": pa.array([i * 1.5 for i in ids])}
    if extra is not None:
        cols["note"] = pa.array([f"n{i}" for i in ids])
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table(cols), path, row_group_size=row_group_size or len(ids))


@pytest.fixture
def dataset(tmp_path):
    root = tmp_path / "sales"
    # year/region partitions; 3 files, uneven row groups, one file with an extra column and int32 ids
    _write(root / "year=2023" / "region=eu" / "part-0.parquet", list(range(0, 7)), row_group_size=3)
    _write(root / "year=2023" / "region=us" / "part-0.parquet", list(range(7, 12)), int32=True)
    _write(root / "year=2024" / "region=__HIVE_DEFAULT_PARTITION__" / "part-0.parquet", list(range(12, 20)),
           extra=True, row_group_size=5)
    (root / "_SUCCESS").write_text("")
    (root / "year=2023" / ".part-0.parquet.crc").write_text("x")
    (root / "_temporary").mkdir()
    _write(root / "_temporary" / "junk.parquet", [999])
    return root


def test_hive_helpers():
    assert hive_pairs("/a/year=2024/m=01/x.parquet") == [("year", "2024"), ("m", "01")]
    assert hive_pairs("/a/k=__HIVE_DEFAULT_PARTITION__/x.parquet") == [("k", NULL_REGION)]
    assert infer_partitions(["/y=1/r=a/f.parquet", "/y=2/r=b/f.parquet"]) == {"y": "BIGINT", "r": "VARCHAR"}
    assert infer_partitions(["/y=1/f.parquet", "/z=2/f.parquet"]) == {}  # inconsistent: no partitions


def test_folder_resolves_to_dataset(dataset):
    src = resolve(str(dataset))
    assert src.is_dataset
    assert len(src.files) == 3  # _SUCCESS, .crc and _temporary are skipped
    assert src.partitions == {"year": "BIGINT", "region": "VARCHAR"}
    assert src.display_name == "sales"
    assert src.size() == sum(p.stat().st_size for p in dataset.rglob("part-0.parquet"))


def test_reader_reads_all_files_in_order(dataset):
    with ParquetReader(resolve(str(dataset)), block_size=4) as r:
        assert r.num_files == 3
        assert r.num_rows == 20
        assert r.all_columns == ["id", "amount", "note", "year", "region"]
        assert r.column_type("id") == pa.int64()  # int32 + int64 widened
        assert r.row_group_rows == [3, 3, 1, 5, 5, 3]
        ids = [r.cell(i, 0) for i in range(20)]
        assert ids == list(range(20))
        assert r.cell(0, 3) == 2023 and r.cell(0, 4) == "eu"
        assert r.cell(19, 3) == 2024 and r.cell(19, 4) == NULL_REGION  # __HIVE_DEFAULT_PARTITION__
        assert r.cell(0, 2) is None and r.cell(15, 2) == "n15"  # column missing in early files
        r.set_columns(["region", "id"])
        assert [r.cell(8, c) for c in range(2)] == [8, "us"]
        streamed = [t for _, t in r.iter_blocks(5)]
        assert sum(t.num_rows for t in streamed) == 20 - 3  # starts at the row group holding row 5
        assert r.source.file_offsets == [0, 7, 12]
        assert "first of 3 files" in r.raw_schema_text


def test_dataset_metadata_and_footer_stats(dataset):
    with ParquetReader(resolve(str(dataset))) as r:
        md = r.metadata
        assert md.num_row_groups == 6 and md.num_rows == 20
        infos = row_group_infos(md)
        assert [i.first_row for i in infos] == [0, 3, 6, 7, 12, 17]
        stats = {s.path: s for s in footer_column_stats(md)}
        assert stats["id"].min == 0 and stats["id"].max == 19
        summary = file_summary(md, r.source.size())
        assert summary["Files"] == 3 and summary["Rows"] == 20


def test_query_engine_over_dataset(dataset, tmp_path):
    with ParquetReader(resolve(str(dataset))) as r:
        e = QueryEngine(r.source, r.all_columns, temp_root=str(tmp_path))
        try:
            res = e.run(ViewSpec("year = 2023 AND id % 2 = 0"), ["id", "region"])
            assert [res.cell(i, 0) for i in range(res.num_rows)] == [0, 2, 4, 6, 8, 10]
            assert [res.file_row(i) for i in range(res.num_rows)] == [0, 2, 4, 6, 8, 10]  # global rows
            # partition pruning skips whole files; row numbers must still count from the dataset start
            res = e.run(ViewSpec("year = 2024 AND id < 14"), ["id"])
            assert [res.cell(i, 0) for i in range(res.num_rows)] == [12, 13]
            assert [res.file_row(i) for i in range(res.num_rows)] == [12, 13]
            cond = "region IS NULL" if NULL_REGION is None else f"region = '{HIVE_NULL}'"
            res = e.run(ViewSpec(cond, (SortKey("id", False),)), ["id"])
            assert [res.cell(i, 0) for i in range(res.num_rows)] == list(range(19, 11, -1))
            out = tmp_path / "out.parquet"
            assert e.export(str(out), "parquet", ["id", "year"]) == 20
            assert pq.read_table(out).column("year").to_pylist()[:7] == [2023] * 7
        finally:
            e.close()


def test_profiler_and_row_group_scan_over_dataset(dataset):
    with ParquetReader(resolve(str(dataset))) as r:
        p = ColumnProfiler(r.source, metadata=r.metadata)
        try:
            prof = p.profile("year", r.column_type("year"))
            assert prof.metrics["Rows"] == 20
            infos = row_group_infos(r.metadata)
            stats = p.row_group_stats("id", [i.first_row for i in infos], r.num_rows)
            assert [s["Rows"] for s in stats] == r.row_group_rows
            assert [s["Min"] for s in stats] == [i.first_row for i in infos]
        finally:
            p.close()


def test_glob_opens_subset(dataset):
    src = resolve(str(dataset / "year=2023" / "*" / "*.parquet"))
    assert src.is_dataset and len(src.files) == 2
    with ParquetReader(src) as r:
        assert r.num_rows == 12


def test_dataset_on_object_store_style_fs(dataset):
    """Same dataset through fsspec's in-memory filesystem (stands in for S3 / MinIO)."""
    fs = fsspec.filesystem("memory")
    for p in dataset.rglob("part-0.parquet"):
        rel = p.relative_to(dataset).as_posix()
        fs.pipe(f"/lake/sales/{rel}", p.read_bytes())
    try:
        src = resolve("memory://lake/sales")
        assert src.is_dataset and len(src.files) == 3
        with ParquetReader(src) as r:
            assert r.num_rows == 20
            p = ColumnProfiler(r.source, metadata=r.metadata)
            try:
                assert p.profile("id", r.column_type("id")).metrics["Rows"] == 20
            finally:
                p.close()
    finally:
        fs.rm("/lake", recursive=True)


def test_empty_folder_is_an_error(tmp_path):
    (tmp_path / "empty").mkdir()
    with pytest.raises(FileNotFoundError):
        resolve(str(tmp_path / "empty"))
