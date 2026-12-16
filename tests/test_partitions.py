import pyarrow as pa
import pyarrow.parquet as pq

from parquet_profiler.core import partitions
from parquet_profiler.core.reader import ParquetReader
from parquet_profiler.core.source import resolve


def test_partition_stats_and_flags(tmp_path):
    root = tmp_path / "t"
    for year, month, n, files in ((2025, 12, 5, 3), (2026, 1, 5, 1), (2026, 2, 0, 1), (2026, 3, 400, 1)):
        d = root / f"year={year}" / f"month={month:02d}"
        d.mkdir(parents=True)
        for i in range(files):
            pq.write_table(pa.table({"x": list(range(n))}, schema=pa.schema([("x", pa.int64())])), d / f"p{i}.parquet")
    with ParquetReader(resolve(str(root))) as r:
        rep = partitions.analyze(r, small_mb=0.0005, large_mb=0.002)  # ~500 B and ~2 KB, to exercise every flag
        assert rep.keys == ["year", "month"]
        by = {(p.values["year"], p.values["month"]): p for p in rep.partitions}
        assert by[("2025", "12")].num_files == 3 and by[("2025", "12")].rows == 15
        assert "3 small files" in by[("2025", "12")].flags
        assert "1 empty" in by[("2026", "02")].flags
        assert any("oversized" in f for f in by[("2026", "03")].flags)
        assert any("median rows" in f for f in by[("2026", "03")].flags)
        assert by[("2026", "01")].where(set(r.all_columns)) == '"year" = \'2026\' AND "month" = \'01\''
        text = partitions.format_text(rep, only_flagged=True)
        assert "year" in text and "small" in rep.summary()


def test_plain_folder_groups_by_subfolder(tmp_path):
    for sub in ("a", "a", "b"):
        d = tmp_path / "f" / sub
        d.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.table({"x": [1]}), d / f"{len(list(d.iterdir()))}.parquet")
    with ParquetReader(resolve(str(tmp_path / "f"))) as r:
        rep = partitions.analyze(r)
        assert rep.keys == ["folder"]
        assert {p.values["folder"]: p.num_files for p in rep.partitions} == {"a": 2, "b": 1}
        assert rep.partitions[0].where(set(r.all_columns)) is None


def test_single_file_is_one_partition(sample_path):
    with ParquetReader(resolve(sample_path)) as r:
        rep = partitions.analyze(r)
        assert len(rep.partitions) == 1 and rep.keys == [] and rep.partitions[0].rows == r.num_rows
