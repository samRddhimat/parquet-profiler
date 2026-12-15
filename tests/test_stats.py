from parquet_profiler.core.reader import ParquetReader
from parquet_profiler.core.source import resolve
from parquet_profiler.core.stats import ColumnProfiler, footer_column_stats, human_bytes


def test_footer_stats(sample_path):
    r = ParquetReader(resolve(sample_path))
    stats = {s.path: s for s in footer_column_stats(r.metadata)}
    assert stats["id"].min == 0 and stats["id"].max == 6233
    assert stats["id"].null_count == 0
    assert stats["always_null"].null_count == 6234
    assert "address.city" in stats


def test_profile_local(sample_path):
    r = ParquetReader(resolve(sample_path))
    p = ColumnProfiler(r.source)
    prof = p.profile("amount", r.column_type("amount"), top_n=5)
    assert prof.metrics["Rows"] == 6234
    assert prof.metrics["Nulls"] > 0
    assert len(prof.top_values) == 5
    assert p.profile("constant", r.column_type("constant")).metrics["Flags"] == "constant"
    assert p.profile("always_null", r.column_type("always_null")).metrics["Flags"] == "all null"
    nested = p.profile("tags", r.column_type("tags"))
    assert nested.metrics["Max list length"] <= 3


def test_profile_remote(memory_url):
    r = ParquetReader(resolve(memory_url))
    prof = ColumnProfiler(r.source).profile("id", r.column_type("id"))
    assert prof.metrics["Max"] == 6233


def test_human_bytes():
    assert human_bytes(512) == "512 B"
    assert human_bytes(2048) == "2.0 KB"
