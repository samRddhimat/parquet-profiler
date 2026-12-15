import pyarrow.parquet as pq
import pytest

from parquet_profiler.core.reader import ParquetReader
from parquet_profiler.core.source import resolve


def make(path, **kw):
    return ParquetReader(resolve(path), **kw)


def test_footer_only_on_open(sample_path):
    r = make(sample_path, block_size=1000)
    assert r.num_rows == 6234
    assert r.row_group_rows == [2500, 2500, 1234]
    assert r.blocks_read == 0
    assert r.cache_info[0] == 0


@pytest.mark.parametrize("row", [0, 999, 1000, 2499, 2500, 4999, 5000, 6233])
def test_cells_match_full_read(sample_path, row):
    full = pq.read_table(sample_path)
    r = make(sample_path, block_size=1000)
    for c, name in enumerate(r.columns):
        assert r.cell(row, c) == full.column(name)[row].as_py()


def test_locate_and_ranges(sample_path):
    r = make(sample_path, block_size=1000)
    assert r.locate(2499) == ((0, 2), 499)
    assert r.locate(2500) == ((1, 0), 0)
    assert r.block_row_range((0, 2)) == (2000, 2500)
    assert r.next_key((0, 2)) == (1, 0)
    assert r.next_key((2, 1)) is None
    with pytest.raises(IndexError):
        r.locate(6234)


def test_cache_is_bounded(sample_path):
    r = make(sample_path, block_size=500, cache_blocks=3)
    for row in range(0, r.num_rows, 250):
        r.cell(row, 0)
    assert r.cache_info[0] == 3


def test_sequential_scroll_decodes_each_block_once(sample_path):
    r = make(sample_path, block_size=500, cache_blocks=2)
    for row in range(0, 2500):
        r.cell(row, 0)
    assert r.blocks_read == 5


def test_column_selection(sample_path):
    r = make(sample_path, block_size=1000)
    r.set_columns(["amount", "id"])
    assert r.columns == ["id", "amount"]  # file order kept
    assert r.get_block((0, 0)).column_names == ["id", "amount"]
    with pytest.raises(ValueError):
        r.set_columns([])
    with pytest.raises(KeyError):
        r.set_columns(["nope"])


def test_iter_blocks_streams_everything(sample_path):
    r = make(sample_path, block_size=1000)
    total = sum(t.num_rows for _, t in r.iter_blocks())
    assert total == r.num_rows
    first_row, tbl = next(r.iter_blocks(start_row=3100))
    assert first_row <= 3100 < first_row + tbl.num_rows


def test_remote_filesystem(memory_url):
    r = make(memory_url, block_size=1000)
    assert not r.source.is_local
    assert r.num_rows == 6234
    assert r.cell(6233, 0) == 6233
