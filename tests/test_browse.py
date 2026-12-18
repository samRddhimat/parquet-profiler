"""Bucket browser: listing buckets and folders, marking Parquet files and tables, choosing what to open."""

import shutil
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from parquet_profiler.core import browse
from parquet_profiler.app import main

FIXTURES = Path(__file__).parent / "fixtures"


def test_url_helpers():
    assert browse.split_url("s3://b/a/x.parquet") == ("s3", "b/a/x.parquet")
    assert browse.split_url("/data/x.parquet") == ("file", "/data/x.parquet")
    assert browse.start_folder("b/a/x.parquet") == "b/a"
    assert browse.start_folder("b/sales/") == "b/sales"
    assert browse.start_folder("b/sales/year=*/*.parquet") == "b/sales"
    assert browse.start_folder("b/t/metadata/v3.metadata.json") == "b/t/metadata"
    assert browse.start_folder("x.parquet") == ""
    assert browse.parent("b/a/c") == "b/a" and browse.parent("b") == ""
    assert browse.to_url("gs", "b/a") == "gs://b/a" and browse.to_url("file", "/x") == "/x"


def test_list_local_folder_marks_tables(tmp_path):
    shutil.copytree(FIXTURES / "delta-dv-small", tmp_path / "lake" / "events")
    (tmp_path / "lake" / "sales").mkdir()
    pq.write_table(pa.table({"x": [1]}), tmp_path / "lake" / "sales" / "part-10.parquet")
    pq.write_table(pa.table({"x": [1]}), tmp_path / "lake" / "sales" / "part-9.parquet")
    (tmp_path / "lake" / "sales" / "_SUCCESS").write_bytes(b"")
    (tmp_path / "lake" / "notes.txt").write_text("hi")
    fs = browse.filesystem("file")
    lake = browse.list_folder(fs, str(tmp_path / "lake"), "file")
    assert [(e.name, e.kind) for e in lake.entries] == [
        ("events", browse.FOLDER), ("sales", browse.FOLDER), ("notes.txt", browse.FILE)]
    assert lake.table is None
    # paths come back in fsspec's form: forward slashes, also on Windows
    assert browse.probe_tables(fs, lake) == {(tmp_path / "lake" / "events").as_posix(): browse.DELTA_TABLE}
    assert lake.path == (tmp_path / "lake").as_posix()
    sales = browse.list_folder(fs, str(tmp_path / "lake" / "sales"), "file")
    assert [e.name for e in sales.entries] == ["_SUCCESS", "part-9.parquet", "part-10.parquet"]  # natural order
    assert sales.parquet_files == 2 and sales.entries[0].is_hidden and not sales.entries[0].openable
    assert sales.entries[1].size and sales.entries[1].mtime is not None
    inside = browse.list_folder(fs, str(tmp_path / "lake" / "events"), "file")
    assert inside.table == browse.DELTA_TABLE


def test_list_minio_buckets_and_folders(minio_bucket):
    opts, bucket = minio_bucket
    fs = browse.filesystem("s3", opts)
    root = browse.list_folder(fs, "", "s3")
    assert (bucket, browse.BUCKET) in [(e.name, e.kind) for e in root.entries]
    top = browse.list_folder(fs, bucket, "s3")
    kinds = {e.name: e.kind for e in top.entries}
    assert kinds["sales"] == browse.FOLDER and kinds["single.parquet"] == browse.PARQUET
    assert next(e for e in top.entries if e.name == "sales").path == f"{bucket}/sales"
    sales = browse.list_folder(fs, f"{bucket}/sales/", "s3", refresh=True)
    assert [e.name for e in sales.entries] == ["year=2023", "year=2024", "_SUCCESS"]
    with pytest.raises(Exception):
        browse.list_folder(fs, "no-such-bucket-pp", "s3")


def test_cli_ls(tmp_path, capsys):
    shutil.copytree(FIXTURES / "delta-dv-small", tmp_path / "events")
    pq.write_table(pa.table({"x": [1]}), tmp_path / "one.parquet")
    assert main([str(tmp_path), "--ls"]) == 0
    out = capsys.readouterr().out
    assert "Delta Lake table" in out and "events/" in out and "Parquet file" in out and "one.parquet" in out
    assert main([str(tmp_path / "events"), "--ls"]) == 0
    out = capsys.readouterr().out
    assert "(Delta Lake table: open this folder)" in out and "_delta_log" not in out and "1 hidden" in out
    assert main([str(tmp_path / "events"), "--ls", "--all"]) == 0
    assert "_delta_log/" in capsys.readouterr().out
