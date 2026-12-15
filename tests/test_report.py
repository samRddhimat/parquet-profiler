import re
from html.parser import HTMLParser

from parquet_profiler.core.profile import ColumnProfiler, Histogram
from parquet_profiler.core.reader import ParquetReader
from parquet_profiler.core.report import build_report, histogram_svg, write_report
from parquet_profiler.core.rowgroups import row_group_infos
from parquet_profiler.core.source import resolve
from parquet_profiler.core.stats import file_summary
from parquet_profiler.core.types import DARK, LIGHT


class _Check(HTMLParser):
    def __init__(self):
        super().__init__()
        self.tags = []
        self.scripts = 0

    def handle_starttag(self, tag, attrs):
        self.tags.append(tag)
        if tag == "script":
            self.scripts += 1


def test_report_contents(sample_path, tmp_path):
    r = ParquetReader(resolve(sample_path))
    p = ColumnProfiler(r.source, metadata=r.metadata)
    profiles = p.profile_many([(c, r.column_type(c)) for c in r.all_columns])
    out = write_report(str(tmp_path / "r.html"), "Profile of sample", sample_path, profiles,
                       summary=file_summary(r.metadata, r.source.size()), row_groups=row_group_infos(r.metadata),
                       version="0.3.0")
    text = open(out, encoding="utf-8").read()
    chk = _Check()
    chk.feed(text)
    assert chk.scripts == 0  # self-contained, no scripts
    assert text.startswith("<!DOCTYPE html>")
    assert "Data quality overview" in text and "Row groups" in text
    assert "All null" in text and "Constant" in text
    assert text.count('<section class="col"') == len(r.all_columns)
    assert text.count("<svg") >= 5  # numbers, text lengths, time, list lengths
    # the app's type colors, light and dark
    assert LIGHT["number"] in text and DARK["number"] in text and "prefers-color-scheme: dark" in text
    assert 'href="#col-address"' not in text or 'id="col-address"' in text
    assert "6,234" in text
    p.close()


def test_report_escapes_and_filter():
    from parquet_profiler.core.profile import ColumnProfile

    prof = ColumnProfile(column="<b>x</b>", metrics={"Rows": 2, "Null %": 0.0}, top_values=[("<script>", 2)],
                         category="text", dtype="string", where="a > 1")
    html = build_report("t", "s3://bucket/<f>.parquet", [prof], where="a > 1")
    assert "<script>" not in html and "&lt;script&gt;" in html and "&lt;b&gt;x&lt;/b&gt;" in html
    assert "Rows matching <code>a &gt; 1</code>" in html


def test_histogram_svg_bars_and_tooltips():
    h = Histogram("value", [0, 10, 20, 30], [5, 0, 15])
    svg = histogram_svg(h, "number")
    assert svg.count('class="b"') == 2  # empty bins draw no bar
    assert svg.count("<title>") == 5  # 2 bars + 3 hover targets
    assert "15 rows (75.0%)" in svg and "var(--c-number)" in svg
    assert re.search(r'aria-label="Histogram, 3 bins', svg)
