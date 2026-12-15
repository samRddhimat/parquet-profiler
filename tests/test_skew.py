import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from parquet_profiler.core.profile import WARNING, ColumnProfiler
from parquet_profiler.core.query import QueryError
from parquet_profiler.core.reader import ParquetReader
from parquet_profiler.core.report import build_report
from parquet_profiler.core.skew import KeySkew, format_key, skew_flags
from parquet_profiler.core.source import resolve


@pytest.fixture(scope="module")
def skewed_path(tmp_path_factory):
    """10,000 rows: customer 'hot' has 4,000 rows, 800 rows have no customer, the rest are spread out."""
    cust, region = [], []
    for i in range(10_000):
        if i < 4000:
            cust.append("hot")
        elif i < 4800:
            cust.append(None)
        else:
            cust.append(f"c{i % 2600}")  # 2,600 keys with 2 rows each
        region.append("north" if i % 2 else "south")
    t = pa.table({"customer": cust, "region": region, "n": list(range(10_000))})
    path = tmp_path_factory.mktemp("skew") / "skewed.parquet"
    pq.write_table(t, path, row_group_size=3000)
    return str(path)


def _p(path):
    r = ParquetReader(resolve(path))
    return r, ColumnProfiler(r.source, metadata=r.metadata)


def codes(res):
    return {f.code for f in res.flags}


def test_heavy_key_found(skewed_path):
    r, p = _p(skewed_path)
    s = p.key_skew(["customer"], top_n=5)
    assert s.rows == 10_000
    assert s.keys == 1 + 1 + 2600  # hot, null, c0..c2599
    assert s.top_keys[0] == (("hot",), 4000) and s.top_keys[1] == ((None,), 800)
    assert s.max_count == 4000 and s.top_share == 0.4
    assert s.skew_ratio == pytest.approx(4000 / (10_000 / 2602))
    assert s.null_key_rows == 800
    assert {"heavy_key", "null_key"} <= codes(s)
    heavy = next(f for f in s.flags if f.code == "heavy_key")
    assert heavy.level == WARNING and "hot" in heavy.message and "40.0%" in heavy.message
    # top 1% of 2,602 keys = 27 keys: hot + null + 25 small ones
    assert s.top_percent_keys == 27 and s.top_percent_rows == 4000 + 800 + 25 * 2
    assert "top_percent" not in codes(s)  # 48.5% is just under the 50% line
    # bands: every key lands in exactly one band and the rows add up
    assert sum(b.keys for b in s.bands) == s.keys and sum(b.rows for b in s.bands) == s.rows
    labels = {b.label: b.keys for b in s.bands}
    assert labels["2–9"] == 2600 and labels["100–999"] == 1 and labels["1,000–9,999"] == 1
    p.close()


def test_composite_key_and_filter(skewed_path):
    r, p = _p(skewed_path)
    s = p.key_skew(["customer", "region"], top_n=3)
    assert s.key_label == "customer + region"
    assert s.top_keys[0][1] == 2000 and len(s.top_keys[0][0]) == 2
    assert format_key(s.top_keys[0][0]) in ("hot · north", "hot · south")
    f = p.key_skew(["customer"], where="n >= 4800")  # leaves only the evenly spread customers
    assert f.where and f.rows == 5200 and f.null_key_rows == 0
    assert not {"heavy_key", "null_key", "top_percent"} & codes(f)
    assert f.skew_ratio == pytest.approx(1.0)
    with pytest.raises(QueryError):
        p.key_skew(["customer"], where="1=1; DROP TABLE x")
    with pytest.raises(ValueError):
        p.key_skew([])
    none = p.key_skew(["customer"], where="n < 0")
    assert none.rows == 0 and codes(none) == {"no_rows"}


def test_few_keys_and_even(sample_path):
    r, p = _p(sample_path)
    cat = p.key_skew(["category"])
    assert cat.keys == 6 and "few_keys" in codes(cat) and not cat.warnings
    ids = p.key_skew(["id"], top_n=2)
    assert ids.keys == 6234 and ids.single_keys == 6234 and ids.skew_ratio == 1.0
    assert codes(ids) == {"even"}


def test_top_percent_rule():
    s = KeySkew(columns=["k"], rows=1000, keys=200, max_count=40, top_keys=[(("a",), 40)],
                top_percent_keys=2, top_percent_rows=600)
    assert "top_percent" in {f.code for f in skew_flags(s)}


def test_cancel(skewed_path):
    r, p = _p(skewed_path)
    p.interrupt()
    with pytest.raises(InterruptedError):
        p.key_skew(["customer"])
    p.reset()
    assert p.key_skew(["customer"]).rows == 10_000


def test_skew_in_report(skewed_path):
    r, p = _p(skewed_path)
    s = p.key_skew(["customer", "region"], top_n=4, where="n < 9000")
    html = build_report("t", skewed_path, [], skew=[s])
    assert "<h2>Key skew</h2>" in html and "Key: customer + region" in html
    assert "Heaviest keys" in html and "hot" in html and "Rows per key" in html
    assert "rows matching <code>n &lt; 9000</code>" in html
    assert "<h2>Key skew</h2>" not in build_report("t", skewed_path, [])
