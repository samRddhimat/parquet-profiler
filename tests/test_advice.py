"""Write-side advice: the tips found, and that the generated PyArrow / DuckDB code really runs."""

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

from parquet_profiler.core import advice as adv
from parquet_profiler.core.advice import IMPORTANT, OK, SUGGEST, TOOLS, advise, format_text, run_advice
from parquet_profiler.core.reader import ParquetReader
from parquet_profiler.core.source import resolve


def _posix(p) -> str:
    return str(p).replace("\\", "/")


def _events(n=60_000, seed=1):
    rng = np.random.default_rng(seed)
    return pa.table({
        "id": np.arange(n),
        "city": rng.choice(["Chennai", "Madurai", "Tiruchirappalli", "Salem", "Coimbatore"], n),
        "ts": pa.array(np.datetime64("2026-01-01") + rng.integers(0, 365 * 86400, n).astype("timedelta64[s]")),
        "amount": rng.normal(100, 10, n),
        "note": rng.choice(["ok", "late", "refund"], n),
    })


def _advise(path, **kw):
    with ParquetReader(resolve(_posix(path)), cache_blocks=1) as r:
        return advise(r, **kw)


def _tip(a, key):
    return next((t for t in a.tips if t.key == key), None)


def _no_backslashes(a):
    for t in a.tips:
        for code in t.code.values():
            assert "\\" not in code, code
    for code in a.recipe.values():
        assert "\\" not in code, code


@pytest.fixture
def badly_written(tmp_path, monkeypatch):
    # tiny data, so lower the "small data" limits instead of writing 100s of MB
    monkeypatch.setattr(adv, "SMALL_DATA_BYTES", 0)
    monkeypatch.setattr(adv, "SMALL_RG_BYTES", 1024 * 1024)
    path = tmp_path / "in dir" / "events.parquet"  # a space in the path, on purpose
    path.parent.mkdir()
    pq.write_table(_events(), path, row_group_size=5_000, compression="snappy", use_dictionary=False)
    return path


def test_badly_written_file_gets_every_tip(badly_written):
    a = _advise(badly_written)
    keys = {t.key: t for t in a.tips}
    assert keys["row_groups"].level == IMPORTANT
    assert keys["row_groups"].settings["row_group_rows"] >= 10_000
    assert keys["compression"].level in (IMPORTANT, SUGGEST)
    assert "smaller" in keys["compression"].title
    assert set(keys["dictionary"].settings["dictionary"]) == {"city", "note"}
    # id is ordered already, but ts (a date-like column) is not: sorting by ts is suggested
    assert keys["sort"].level == SUGGEST and keys["sort"].settings == {"sort": ["ts"]}
    assert "ordered by `id`" in keys["sort"].why
    assert keys["partition"].level == OK  # far too small to partition
    for t in a.actionable:
        assert set(t.code) == set(TOOLS) and all(t.code.values())
    assert set(a.recipe) == set(TOOLS)
    _no_backslashes(a)
    text = format_text(a, "DuckDB")
    assert "Rewrite recipe" in text and "--- DuckDB" in text and "--- Spark" not in text


def _check_rewritten(path, rows, sort_col="ts"):
    pf = pq.ParquetFile(path)
    assert pf.metadata.num_rows == rows
    assert pf.metadata.row_group(0).column(0).compression == "ZSTD"
    col = pf.read(columns=[sort_col]).column(0).to_pylist()
    assert col == sorted(col)
    return pf


def test_pyarrow_recipe_runs(badly_written):
    a = _advise(badly_written)
    exec(a.recipe["PyArrow"], {})  # noqa: S102 - code the app generated
    out = badly_written.parent / "events_optimized.parquet"
    pf = _check_rewritten(out, 60_000)
    assert pf.metadata.num_row_groups < 12
    rewritten = _advise(out)
    assert not [t for t in rewritten.actionable if t.key in ("compression", "dictionary", "sort")]


def test_duckdb_recipe_runs(badly_written):
    a = _advise(badly_written)
    con = duckdb.connect()
    con.execute(a.recipe["DuckDB"])
    _check_rewritten(badly_written.parent / "events_optimized.parquet", 60_000)


def test_spark_code_shape(badly_written):
    code = _advise(badly_written).recipe["Spark"]
    assert 'spark.read.parquet("' in code and ".sortWithinPartitions('ts')" in code
    assert '.option("compression", "zstd")' in code and "parquet.block.size" in code


def test_well_written_file_needs_nothing(tmp_path):
    path = tmp_path / "good.parquet"
    t = _events().sort_by("ts")
    pq.write_table(t, path, row_group_size=10_000, compression="zstd")
    a = _advise(path)
    assert not a.actionable, [t.title for t in a.actionable]
    assert "nothing to change" in a.summary()
    assert _tip(a, "sort").title == "Already ordered by `ts`"
    assert a.recipe == {}


def test_small_files_and_too_fine_partitions(tmp_path, monkeypatch):
    monkeypatch.setattr(adv, "SMALL_FILE_DATA_BYTES", 0)
    root = tmp_path / "sales"
    t = _events(20_000)
    days = t.column("ts").cast(pa.date32()).cast(pa.string())
    t = t.append_column("month", pc.utf8_slice_codeunits(days, 0, 7)).append_column("day", days)
    pq.write_to_dataset(t, root, partition_cols=["month", "day"])  # ~365 folders of ~50 rows
    with ParquetReader(resolve(_posix(root)), cache_blocks=1) as r:
        a = advise(r)
        n_files = r.num_files
    files = _tip(a, "files")
    assert files.level == IMPORTANT and files.settings == {"files": 1}
    part = _tip(a, "partition")
    assert part.level == IMPORTANT and part.settings == {"partition": ["month"]}
    assert "`month` only" in part.why
    _no_backslashes(a)
    con = duckdb.connect()
    con.execute(a.recipe["DuckDB"])
    out = _posix(root) + "_optimized"
    got = con.execute(f"SELECT count(*), count(DISTINCT filename) FROM read_parquet('{out}/**/*.parquet', "
                      "filename = true)").fetchone()
    assert got[0] == 20_000 and got[1] < n_files
    exec(a.recipe["PyArrow"].replace("_optimized", "_optimized_pa"), {})  # noqa: S102
    back = pq.ParquetDataset(_posix(root) + "_optimized_pa").read()
    assert back.num_rows == 20_000


def test_partition_column_suggested_for_big_unpartitioned_data(tmp_path, monkeypatch):
    monkeypatch.setattr(adv, "MIN_PARTITION_BYTES", 1)
    path = tmp_path / "big.parquet"
    pq.write_table(_events(), path, compression="zstd")
    with ParquetReader(resolve(_posix(path)), cache_blocks=1) as r:
        a = run_advice(r, partition_min_bytes=0)  # DuckDB counts distinct values over all rows
    part = _tip(a, "partition")
    assert part.level == SUGGEST
    # the date of ts has 365 values: the most partitions that are still "big enough" here
    assert part.settings == {"partition_date": "ts"}
    code = a.recipe["DuckDB"]
    assert 'CAST("ts" AS DATE) AS "ts_date"' in code and 'PARTITION_BY ("ts_date")' in code
    duckdb.connect().execute(code)
    assert (tmp_path / "big_optimized").is_dir()


def test_no_good_partition_column(tmp_path):
    path = tmp_path / "mid.parquet"
    pq.write_table(_events(), path, compression="zstd")
    a = _advise(path, partition_min_bytes=0)  # data counts as big, but every partition would be tiny
    part = _tip(a, "partition")
    assert part.level == OK and "too small" in part.why


def test_single_row_group_suggests_sort_by_date(tmp_path):
    path = tmp_path / "one.parquet"
    pq.write_table(_events(), path, compression="zstd")
    sort = _tip(_advise(path), "sort")
    assert sort.level == SUGGEST and sort.settings == {"sort": ["ts"]}


def test_missing_statistics(tmp_path):
    path = tmp_path / "nostats.parquet"
    pq.write_table(_events(5_000), path, compression="zstd", write_statistics=False)
    tip = _tip(_advise(path), "statistics")
    assert tip is not None and tip.level == SUGGEST and "write_statistics=True" in tip.code["PyArrow"]


def test_delta_table_uses_optimize(tmp_path, monkeypatch):
    deltalake = pytest.importorskip("deltalake")
    monkeypatch.setattr(adv, "SMALL_FILE_DATA_BYTES", 0)
    path = _posix(tmp_path / "orders")
    for i in range(6):
        deltalake.write_deltalake(path, _events(2_000, seed=i), mode="append")
    with ParquetReader(resolve(path), cache_blocks=1) as r:
        a = advise(r)
    assert _tip(a, "files").level == IMPORTANT
    assert "OPTIMIZE delta.`" in a.recipe["Spark"]
    assert "dt.optimize." in a.recipe["PyArrow"]
    assert "delta_scan('" in a.recipe["DuckDB"]
    _no_backslashes(a)
    ns = {}
    exec(a.recipe["PyArrow"].replace("dt.vacuum(", "(lambda **k: None)("), ns)  # noqa: S102 - compacts in place
    dt = deltalake.DeltaTable(path)
    assert len(dt.file_uris()) < 6
    with ParquetReader(resolve(path), cache_blocks=1) as r:
        assert r.num_rows == 12_000


def test_iceberg_table_uses_table_commands(tmp_path, monkeypatch):
    pytest.importorskip("pyiceberg_core")
    pytest.importorskip("fastavro")
    sql = pytest.importorskip("pyiceberg.catalog.sql")
    monkeypatch.setattr(adv, "SMALL_FILE_DATA_BYTES", 0)
    cat = sql.SqlCatalog("t", uri=f"sqlite:///{_posix(tmp_path)}/cat.db", warehouse=f"file://{_posix(tmp_path)}/wh")
    cat.create_namespace("db")
    t = cat.create_table("db.ev", schema=_events(10).schema)
    for i in range(5):
        t.append(_events(2_000, seed=i))
    root = t.metadata_location.replace("file://", "").rsplit("/metadata/", 1)[0]
    with ParquetReader(resolve(root), cache_blocks=1) as r:
        a = advise(r)
    assert "rewrite_data_files" in a.recipe["Spark"]
    assert "tx.set_properties(" in a.recipe["PyArrow"]
    assert "iceberg_scan('" in a.recipe["DuckDB"]
    _no_backslashes(a)


def test_cli_advise(badly_written, capsys):
    from parquet_profiler.app import main

    assert main([_posix(badly_written), "--advise", "--tool", "pyarrow"]) == 0
    out = capsys.readouterr().out
    assert "Write advice:" in out and "--- PyArrow" in out and "--- DuckDB" not in out
    assert main([str(badly_written), "--advise"]) == 0  # native (Windows) path works too
    assert "--- Spark" in capsys.readouterr().out


def test_minio_code_has_endpoint_but_no_secrets(minio_bucket):
    import s3fs

    opts, bucket = minio_bucket
    fs = s3fs.S3FileSystem(skip_instance_cache=True, **opts)
    with fs.open(f"{bucket}/advice/events.parquet", "wb") as f:
        pq.write_table(_events(5_000), f, compression="snappy", row_group_size=1_000)
    with ParquetReader(resolve(f"s3://{bucket}/advice/events.parquet", opts), cache_blocks=1) as r:
        a = advise(r)
    assert a.recipe
    host = opts["endpoint_url"].split("://", 1)[1]
    assert f"ENDPOINT '{host}'" in a.recipe["DuckDB"] and f"s3://{bucket}/advice/events" in a.recipe["DuckDB"]
    assert "fs.s3a.endpoint" in a.recipe["Spark"] and f"s3a://{bucket}/advice/" in a.recipe["Spark"]
    secrets = [opts.get("key"), opts.get("secret")]
    for code in a.recipe.values():
        for value in filter(None, secrets):
            assert value not in code
