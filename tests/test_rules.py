"""Quality rules: parsing, per-file and whole-table results."""

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from parquet_profiler.core.reader import ParquetReader
from parquet_profiler.core.rules import (
    WARN, WHOLE_TABLE, RuleError, RuleRunner, file_schemas, format_text, parse_rule, parse_rules, run_rules,
)
from parquet_profiler.core.source import resolve


@pytest.fixture
def folder(tmp_path):
    root = tmp_path / "sales"
    (root / "day=1").mkdir(parents=True)
    (root / "day=2").mkdir()
    pq.write_table(pa.table({"id": [1, 2, 3], "amount": [5.0, 7.0, None], "email": ["a", None, "c"]}),
                   root / "day=1" / "p.parquet")
    pq.write_table(pa.table({"id": [3, 4, 4], "amount": [-1.0, 2.0, 3.0]}), root / "day=2" / "p.parquet")
    return root


def _run(url, text):
    with ParquetReader(resolve(str(url))) as r:
        runner = RuleRunner(r.source, file_schemas(r))
        try:
            return runner.run(parse_rules(text))
        finally:
            runner.close()


def _res(report, rule_text):
    rule = next(r for r in report.rules if r.text == rule_text)
    out = {}
    for x in report.results:
        if x.rule is rule:
            out[WHOLE_TABLE if x.file == WHOLE_TABLE else x.file.split("/")[-2]] = x
    return out


def test_parse():
    r = parse_rule("warn: check status IN ('a', 'b#c')  # trailing comment")
    assert r.kind == "check" and r.severity == WARN
    assert parse_rules("check x IN ('a#b')  # c")[0].expr == "x IN ('a#b')"
    assert parse_rule("unique a, b").columns == ["a", "b"]
    assert (parse_rule("null_pct email <= 5%").op, parse_rule("null_pct email <= 5").value) == ("<=", 5.0)
    assert parse_rule("rows >= 10").value == 10
    with pytest.raises(RuleError, match="line 2"):
        parse_rules("rows >= 1\nfrobnicate x")
    with pytest.raises(RuleError):
        parse_rule("check 1; DROP TABLE x")


def test_rules_per_file_and_whole_table(folder):
    rep = _run(folder, """
        not_null amount
        unique id
        check amount > 0
        warn: null_pct email <= 10
        rows >= 3
        columns id, email
    """)
    nn = _res(rep, "not_null amount")
    assert (nn["day=1"].passed, nn["day=1"].failing, nn["day=2"].passed) == (False, 1, True)
    assert nn[WHOLE_TABLE].failing == 1
    uq = _res(rep, "unique id")
    assert uq["day=1"].passed and not uq["day=2"].passed and uq["day=2"].failing == 1  # 4 twice
    assert uq[WHOLE_TABLE].failing == 2 and "×2" in uq[WHOLE_TABLE].message  # 3 across files, 4 within one
    ck = _res(rep, "check amount > 0")
    assert ck["day=1"].passed  # NULL amount doesn't fail a check
    assert ck["day=2"].failing == 1
    np_ = _res(rep, "warn: null_pct email <= 10")
    assert np_["day=1"].status == "warn" and "33.33%" in np_["day=1"].message
    assert np_["day=2"].status == "warn"  # column missing in that file: all null
    assert all(x.passed for x in _res(rep, "rows >= 3").values())
    cols = _res(rep, "columns id, email")
    assert cols["day=1"].passed and not cols["day=2"].passed and "email" in cols["day=2"].message
    # file paths are fsspec paths: forward slashes on every OS (C:/Users/... on Windows)
    status = {path.replace("\\", "/").split("/")[-2]: v for path, v in rep.file_status().items()}
    assert status == {"day=1": "fail", "day=2": "fail"}
    assert not rep.ok
    text = format_text(rep, only_problems=True)
    assert "[FAIL] unique id" in text and "[PASS]" not in text


def test_broken_rule_does_not_stop_others(folder):
    rep = _run(folder, "check nosuch > 1\nrows >= 1\nunique nosuch")
    assert _res(rep, "check nosuch > 1")[WHOLE_TABLE].status == "error in rule"
    assert _res(rep, "unique nosuch")[WHOLE_TABLE].error
    assert all(x.passed for x in _res(rep, "rows >= 1").values())
    assert not rep.ok


def test_single_file_and_failing_filter(sample_path):
    rep = run_rules(sample_path, "not_null id\nrows >= 1000\ncheck quantity >= 0")
    assert rep.ok, format_text(rep)
    assert parse_rule("check amount > 0").failing_filter() == "NOT (amount > 0)"
    assert parse_rule("not_null a, b").failing_filter() == '"a" IS NULL OR "b" IS NULL'
    assert parse_rule("unique a").failing_filter() is None
