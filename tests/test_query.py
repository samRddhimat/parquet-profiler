import csv

import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

from parquet_profiler.core.query import FILE_ROW, QueryEngine, QueryError, SortKey, ViewSpec
from parquet_profiler.core.reader import ParquetReader
from parquet_profiler.core.source import resolve


@pytest.fixture
def engine(sample_path, tmp_path):
    r = ParquetReader(resolve(sample_path))
    e = QueryEngine(r.source, r.all_columns, memory_limit="256MB", temp_root=str(tmp_path))
    yield e, r
    e.close()
    r.close()


def test_view_spec_basics():
    assert ViewSpec().is_identity
    assert ViewSpec("  WHERE amount > 1; ").clean_where == "amount > 1"
    assert not ViewSpec("", (SortKey("id"),)).is_identity
    assert ViewSpec("x = 1", (SortKey("a", False),)).describe() == "WHERE x = 1 ORDER BY a DESC"


def test_filter_matches_pyarrow(engine, sample_path):
    e, r = engine
    res = e.run(ViewSpec("amount > 100 AND quantity < 5"), r.columns, block_size=300, cache_blocks=2)
    full = pq.read_table(sample_path)
    mask = pc.and_(pc.greater(full["amount"], 100), pc.less(full["quantity"], 5))
    expected = full.filter(mask)
    assert res.num_rows == expected.num_rows > 0
    ids = [res.cell(i, 0) for i in range(res.num_rows)]
    assert ids == expected["id"].to_pylist()  # file order kept when there is no sort
    assert res.cache_info[0] <= 2  # paging stays bounded
    # hidden row-number column maps back to the file
    assert [res.file_row(i) for i in range(0, res.num_rows, 300)] == ids[::300]


def test_sort_desc_with_stable_ties(engine, sample_path):
    e, r = engine
    res = e.run(ViewSpec("", (SortKey("quantity", False), SortKey("id"))), ["id", "quantity"], block_size=1000)
    assert res.num_rows == r.num_rows
    rows = [(res.cell(i, 1), res.cell(i, 0)) for i in range(res.num_rows)]
    assert rows == sorted(rows, key=lambda t: (-t[0], t[1]))


def test_sort_puts_nulls_last(engine):
    e, r = engine
    res = e.run(ViewSpec("", (SortKey("amount"),)), ["id", "amount"])
    vals = [res.cell(i, 1) for i in range(res.num_rows)]
    nn = [v for v in vals if v is not None]
    assert nn == sorted(nn)
    assert vals[-1] is None and vals[len(nn) - 1] is not None


def test_filter_on_nested_and_hidden_columns(engine):
    e, r = engine
    res = e.run(ViewSpec("list_contains(tags, 'sale') AND address.city = 'Chennai'"), ["id"])
    assert 0 < res.num_rows < r.num_rows
    assert res.columns == ["id"]
    blk = res.get_block((0, 0))
    assert blk.column_names == ["id", FILE_ROW]


def test_empty_result(engine):
    e, r = engine
    res = e.run(ViewSpec("id < 0"), r.columns)
    assert res.num_rows == 0
    assert res.next_key((0, 0)) is None


@pytest.mark.parametrize(
    "where",
    [
        "1=1); DROP TABLE x; --",
        "1=1)) ; COPY (SELECT 1) TO 'evil.csv'; SELECT ((1",
        "amount >",
        "no_such_column = 1",
    ],
)
def test_bad_filters_are_rejected(engine, where):
    e, r = engine
    with pytest.raises(QueryError):
        e.run(ViewSpec(where), r.columns)


def test_validate_reads_no_data(engine):
    e, r = engine
    e.validate(ViewSpec("amount > 3 -- trailing comment"), r.columns)
    with pytest.raises(QueryError):
        e.validate(ViewSpec("nope = 1"), r.columns)


def test_unknown_sort_column(engine):
    e, r = engine
    with pytest.raises(QueryError):
        e.select_sql(ViewSpec("", (SortKey("nope"),)), r.columns)


def test_close_drops_table(engine):
    e, r = engine
    res = e.run(ViewSpec("id < 10"), r.columns)
    res.close()
    with pytest.raises(RuntimeError):
        res.get_block((0, 0))
    res2 = e.run(ViewSpec("id < 10"), r.columns)  # engine still usable
    assert res2.num_rows == 10


def test_export_view_csv(engine, tmp_path):
    e, r = engine
    res = e.run(ViewSpec("id < 50", (SortKey("id", False),)), ["id", "amount", "tags"])
    out = tmp_path / "view.csv"
    assert e.export(str(out), "csv", res.columns, res) == 50
    with open(out, newline="") as f:
        rows = list(csv.DictReader(f))
    assert [int(x["id"]) for x in rows] == list(range(49, -1, -1))  # sorted order kept
    assert list(rows[0]) == ["id", "amount", "tags"]  # no hidden row-number column


def test_export_whole_file_parquet(engine, tmp_path, sample_path):
    e, r = engine
    out = tmp_path / "all.parquet"
    e.export(str(out), "parquet", ["id", "address"])
    t = pq.read_table(out)
    assert t.num_rows == r.num_rows
    assert t.column_names == ["id", "address"]
    assert t["id"].to_pylist() == list(range(r.num_rows))


def test_export_bad_format(engine, tmp_path):
    e, r = engine
    with pytest.raises(ValueError):
        e.export(str(tmp_path / "x.xlsx"), "xlsx", ["id"])


def test_remote_filter_and_sort(memory_url, tmp_path):
    r = ParquetReader(resolve(memory_url))
    e = QueryEngine(r.source, r.all_columns, temp_root=str(tmp_path))
    try:
        res = e.run(ViewSpec("id >= 6000", (SortKey("id", False),)), ["id", "customer"])
        assert res.num_rows == 234
        assert res.cell(0, 0) == 6233
        assert res.file_row(0) == 6233
    finally:
        e.close()


def test_engine_cleans_temp_dir(sample_path, tmp_path):
    import os

    r = ParquetReader(resolve(sample_path))
    e = QueryEngine(r.source, r.all_columns, temp_root=str(tmp_path))
    e.run(ViewSpec("id < 5"), r.columns)
    assert os.path.isdir(e.tmpdir) and e.disk_usage() > 0
    e.close()
    assert not os.path.exists(e.tmpdir)
