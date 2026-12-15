import math
from datetime import datetime

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from parquet_profiler.core.profile import (
    INFO,
    WARNING,
    ColumnProfiler,
    bin_layout,
    footer_column_info,
    footer_flags,
    nice_step,
)
from parquet_profiler.core.query import QueryError
from parquet_profiler.core.reader import ParquetReader
from parquet_profiler.core.rowgroups import chunk_stats, row_group_infos, scan_expression
from parquet_profiler.core.source import resolve
from parquet_profiler.core.stats import footer_column_stats


@pytest.fixture(scope="module")
def messy_path(tmp_path_factory):
    """A small file with the kinds of problems the quality checks look for."""
    n = 1000
    codes = [str(i) for i in range(n)]
    codes[10], codes[20], codes[30] = "n/a", "unknown", "n/a"  # 3 non-numbers among numbers
    t = pa.table({
        "code": codes,
        "score": [float("nan") if i % 100 == 0 else (float("inf") if i == 7 else i / 10) for i in range(n)],
        "mostly_null": [i if i % 4 == 0 else None for i in range(n)],
        "name": ["" if i % 50 == 0 else (" padded " if i == 3 else f"n{i % 7}") for i in range(n)],
        "when": [datetime(2024, 1, 1 + i % 28) for i in range(n)],
        "flag": [i % 3 == 0 for i in range(n)],
        "same": [5] * n,
        "date_text": ["2024-01-0" + str(1 + i % 9) for i in range(n)],
    })
    path = tmp_path_factory.mktemp("messy") / "messy.parquet"
    pq.write_table(t, path, row_group_size=400)
    return str(path)


def _prof(path):
    r = ParquetReader(resolve(path))
    return r, ColumnProfiler(r.source, metadata=r.metadata)


def codes(prof):
    return {f.code for f in prof.flags}


def test_nice_step_and_bins():
    assert nice_step(0.7) == 1 and nice_step(13) == 20 and nice_step(240) == 250
    start, width, n = bin_layout(0.71, 741.12, 20, False)
    assert start <= 0.71 and start + n * width > 741.12 and width == 50
    assert bin_layout(1, 5, 20, True) == (1.0, 1.0, 5)  # small integer range: one bin per value
    start, width, n = bin_layout(0, 6233, 20, True)
    assert width == 500 and start + n * width > 6233 and n <= 20
    assert bin_layout(3, 3, 20, False)[2] == 1


def test_numeric_profile_histogram_and_outliers(sample_path):
    r, p = _prof(sample_path)
    prof = p.profile("amount", r.column_type("amount"), top_n=5, bins=10)
    m = prof.metrics
    assert m["Rows"] == 6234 and m["Nulls"] > 0
    assert m["Median (approx.)"] > 0 and m["Mean"] > 0
    h = prof.histogram
    assert h is not None and h.kind == "value"
    assert h.total == m["Non-null"]  # every non-null value lands in exactly one bin
    assert h.edges[0] <= m["Min"] and h.edges[-1] >= m["Max"]
    assert m["Outliers (1.5×IQR)"] >= m["Extreme outliers (3×IQR)"] >= 0
    assert prof.category == "number" and len(prof.top_values) == 5
    assert list(m)[:4] == ["Rows", "Non-null", "Nulls", "Null %"]
    p.close()


def test_integer_histogram_has_one_bin_per_small_value(sample_path):
    r, p = _prof(sample_path)
    h = p.profile("quantity", r.column_type("quantity"), bins=30).histogram
    assert h.integer and len(h.counts) == 19 and h.label(0) == "1"
    assert h.total == 6234


def test_text_time_list_and_boolean(sample_path):
    r, p = _prof(sample_path)
    text = p.profile("customer", r.column_type("customer"))
    assert text.histogram.kind == "length" and text.category == "text"
    assert text.metrics["Min length"] >= 6
    when = p.profile("created_at", r.column_type("created_at"), bins=12)
    assert when.histogram.kind == "time" and len(when.histogram.counts) == 12
    assert isinstance(when.histogram.edges[0], datetime) and when.histogram.total == 6234
    assert "2024" in when.histogram.label(0)
    tags = p.profile("tags", r.column_type("tags"))
    assert tags.histogram.kind == "length" and tags.metrics["Max list length"] <= 3
    assert tags.top_values == []
    flag = p.profile("is_member", r.column_type("is_member"))
    assert flag.histogram is None and {v for v, _ in flag.top_values} == {True, False}
    cat = p.profile("category", r.column_type("category"))  # dictionary-encoded strings
    assert cat.metrics["Distinct (approx.)"] == 6


def test_footer_shortcuts(sample_path):
    r, p = _prof(sample_path)
    null = p.profile("always_null", r.column_type("always_null"))
    assert null.from_footer and codes(null) == {"all_null"} and null.metrics["Flags"] == "all null"
    const = p.profile("constant", r.column_type("constant"))
    assert const.from_footer and "constant" in codes(const) and const.top_values == [("v1", 6234)]
    # with a filter the footer can't be used
    filt = p.profile("constant", r.column_type("constant"), where="id < 10")
    assert not filt.from_footer and filt.metrics["Rows"] == 10 and "constant" in codes(filt)
    info = footer_column_info(r.metadata, "id")
    assert info["nulls"] == 0 and info["min"] == 0 and info["max"] == 6233


def test_quality_flags(messy_path):
    r, p = _prof(messy_path)
    code = p.profile("code", r.column_type("code"))
    assert "type_outliers" in codes(code)
    msg = next(f.message for f in code.flags if f.code == "type_outliers")
    assert "'n/a'" in msg and "3 are not" in msg
    score = p.profile("score", r.column_type("score"))
    assert {"nan", "infinite"} <= codes(score)
    assert score.metrics["NaN"] == 10 and math.isfinite(score.metrics["Max"])
    assert "high_nulls" in codes(p.profile("mostly_null", r.column_type("mostly_null")))
    name = p.profile("name", r.column_type("name"))
    assert {"empty_strings", "padded"} <= codes(name)
    assert "constant" in codes(p.profile("same", r.column_type("same")))
    dt = p.profile("date_text", r.column_type("date_text"))
    assert "dates_as_text" in codes(dt) and all(f.level == INFO for f in dt.flags)
    assert all(f.level in (WARNING, INFO) for f in code.flags)


def test_profile_respects_filter(sample_path):
    r, p = _prof(sample_path)
    prof = p.profile("amount", r.column_type("amount"), where="category = 'books' AND amount > 100")
    assert prof.where and prof.metrics["Source"] == "filtered scan"
    assert prof.metrics["Min"] > 100 and prof.histogram.total == prof.metrics["Non-null"]
    with pytest.raises(QueryError):
        p.profile("amount", r.column_type("amount"), where="1=1); DROP TABLE x; --")
    empty = p.profile("id", r.column_type("id"), where="id < 0")
    assert empty.metrics["Rows"] == 0 and codes(empty) == {"no_rows"}


def test_profile_many_and_cancel(sample_path):
    r, p = _prof(sample_path)
    seen = []
    out = p.profile_many([(c, r.column_type(c)) for c in ("id", "amount")], on_progress=lambda i, n, c: seen.append(c))
    assert [x.column for x in out] == ["id", "amount"] and seen == ["id", "amount"]
    assert p.progress_fraction == 1.0
    p.interrupt()
    with pytest.raises(InterruptedError):
        p.profile("id", r.column_type("id"))
    p.reset()
    assert p.profile("id", r.column_type("id")).metrics["Max"] == 6233
    p.close()


def test_profile_remote(memory_url):
    r, p = _prof(memory_url)
    prof = p.profile("amount", r.column_type("amount"))
    assert prof.histogram.total == prof.metrics["Non-null"]


def test_footer_flags(sample_path):
    r = ParquetReader(resolve(sample_path))
    flags = {s.path: footer_flags(s, r.num_rows) for s in footer_column_stats(r.metadata)}
    assert [f.code for f in flags["always_null"]] == ["all_null"]
    assert [f.code for f in flags["constant"]] == ["constant"]
    assert flags["id"] == [] and flags["tags.list.element"] == []  # list leaves are not judged


def test_row_group_footer_and_scan(sample_path):
    r, p = _prof(sample_path)
    infos = row_group_infos(r.metadata)
    assert [i.rows for i in infos] == [2500, 2500, 1234]
    assert [i.first_row for i in infos] == [0, 2500, 5000]
    assert all(i.compressed > 0 and i.ratio for i in infos)
    st = chunk_stats(r.metadata, "id")
    assert (st[1].min, st[1].max, st[1].nulls) == (2500, 4999, 0)
    assert chunk_stats(r.metadata, "address.city")[0].has_min_max
    first = [i.first_row for i in infos]
    scan = p.row_group_stats('"id"', first, r.num_rows)
    assert [d["Rows"] for d in scan] == [2500, 2500, 1234]
    assert scan[2]["Min"] == 5000 and scan[2]["Max"] == 6233
    assert all(d["Distinct (approx.)"] <= d["Non-null"] for d in scan)
    # with a filter: matching rows per group; uneven group bounds take the range-join path
    filt = p.row_group_stats('"id"', [0, 100, 2500], r.num_rows, where="id >= 50 AND id < 3000")
    assert [d["Rows"] for d in filt] == [50, 2400, 500]
    none = p.row_group_stats('"id"', first, r.num_rows, where="id >= 6000")
    assert [d["Rows"] for d in none] == [0, 0, 234] and none[0]["Min"] is None


def test_scan_expression():
    cols = ["id", "address", "tags", "odd.name"]
    assert scan_expression("id", cols, {"address"}) == ('"id"', True)
    assert scan_expression("address.city", cols, {"address"}) == ('"address"."city"', True)
    assert scan_expression("tags.list.element", cols, {"address"}) == ('"tags"', False)
    assert scan_expression("odd.name", cols, set()) == ('"odd.name"', True)
    assert scan_expression("missing.x", cols, set()) is None
