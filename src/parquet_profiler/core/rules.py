"""Data quality rules: simple checks that pass or fail for every file of a table (and the table as a whole).

Rules are plain text, one per line (``#`` starts a comment)::

    not_null id, city               # no nulls in these columns
    unique order_id                 # no duplicate values (several columns: a composite key)
    unique order_id, line_no
    check amount > 0                # a SQL condition every row must meet
    check status IN ('new', 'paid', 'shipped')
    null_pct email <= 5             # at most 5% nulls
    rows >= 1                       # row count per file (>=, <=, >, <, =)
    columns id, amount, city        # these columns exist in every file (footer only)
    warn: check discount < 0.5      # "warn:" makes a failure a warning instead of an error

``check`` follows SQL: a row where the condition is NULL (say ``amount`` is
null) does not fail it; add ``not_null amount`` for that. ``unique`` counts
NULL as a value like any other.

All rules except ``unique`` share one scan of the data; each ``unique`` rule
needs a scan of its own. DuckDB does the work, streaming, with the app's
memory limit.
"""

from __future__ import annotations

import re
import tempfile
import threading
from dataclasses import dataclass, field

from .source import Source

ERROR = "error"
WARN = "warn"
KINDS = ("not_null", "unique", "check", "null_pct", "rows", "columns")
WHOLE_TABLE = "(whole table)"

_OPS = {">=": lambda a, b: a >= b, "<=": lambda a, b: a <= b, ">": lambda a, b: a > b, "<": lambda a, b: a < b,
        "=": lambda a, b: a == b, "==": lambda a, b: a == b, "!=": lambda a, b: a != b}
_CMP = re.compile(r"^(>=|<=|==|!=|>|<|=)\s*(-?\d+(?:\.\d+)?)$")

EXAMPLE = """# One rule per line. Lines starting with # are comments.
# not_null id, city
# unique id
# check amount > 0
# null_pct email <= 5
# rows >= 1
# columns id, amount
# warn: check discount < 0.5
"""


class RuleError(ValueError):
    """A rule line that can't be understood."""


def _qi(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _split_cols(text: str) -> list[str]:
    cols = [c.strip().strip('"') for c in text.split(",") if c.strip()]
    if not cols:
        raise RuleError("name at least one column")
    return cols


@dataclass
class Rule:
    kind: str
    columns: list[str] = field(default_factory=list)
    expr: str = ""  # check: the SQL condition
    op: str = ""  # rows / null_pct: comparison
    value: float = 0.0
    severity: str = ERROR
    line: int = 0
    text: str = ""

    @property
    def label(self) -> str:
        return self.text

    def failing_filter(self) -> str | None:
        """SQL WHERE that shows the rows breaking this rule, or None (unique, rows, columns)."""
        if self.kind == "check":
            return f"NOT ({self.expr})"
        if self.kind in ("not_null", "null_pct"):
            return " OR ".join(f"{_qi(c)} IS NULL" for c in self.columns)
        return None


def _strip_comment(line: str) -> str:
    """Drop a trailing # comment, but not a # inside quotes."""
    out, quote = [], None
    for ch in line:
        if quote:
            if ch == quote:
                quote = None
        elif ch in "'\"":
            quote = ch
        elif ch == "#":
            break
        out.append(ch)
    return "".join(out).strip()


def parse_rules(text: str) -> list[Rule]:
    rules = []
    errors = []
    for n, raw in enumerate(text.splitlines(), 1):
        line = _strip_comment(raw)
        if not line:
            continue
        try:
            rules.append(parse_rule(line, n))
        except RuleError as exc:
            errors.append(f"line {n}: {exc}")
    if errors:
        raise RuleError("; ".join(errors))
    return rules


def parse_rule(line: str, n: int = 0) -> Rule:
    text = line.strip()
    severity = ERROR
    m = re.match(r"^(warn|warning|error)\s*:\s*(.*)$", text, re.I)
    if m:
        severity = WARN if m.group(1).lower().startswith("warn") else ERROR
        text = m.group(2).strip()
    m = re.match(r"^(\w+)\s*(.*)$", text)
    if not m:
        raise RuleError(f"can't read '{line}'")
    kind, rest = m.group(1).lower(), m.group(2).strip()
    kind = {"notnull": "not_null", "not_nulls": "not_null", "check": "check", "expect": "check",
            "row_count": "rows", "nulls_pct": "null_pct", "null_percent": "null_pct",
            "required_columns": "columns"}.get(kind, kind)
    rule = Rule(kind, severity=severity, line=n, text=line.strip())
    if kind in ("not_null", "unique", "columns"):
        rule.columns = _split_cols(rest)
    elif kind == "check":
        if not rest:
            raise RuleError("check needs a condition, e.g. check amount > 0")
        if ";" in rest:
            raise RuleError("a check is one condition, without ';'")
        rule.expr = rest
    elif kind == "rows":
        cm = _CMP.match(rest)
        if not cm:
            raise RuleError("rows needs a comparison, e.g. rows >= 1")
        rule.op, rule.value = cm.group(1), float(cm.group(2))
    elif kind == "null_pct":
        mm = re.match(r"^(.+?)\s*(>=|<=|==|!=|>|<|=)\s*(-?\d+(?:\.\d+)?)\s*%?$", rest)
        if not mm:
            raise RuleError("null_pct needs a column and a limit, e.g. null_pct email <= 5")
        rule.columns = _split_cols(mm.group(1))
        if len(rule.columns) != 1:
            raise RuleError("null_pct takes one column")
        rule.op, rule.value = mm.group(2), float(mm.group(3))
    else:
        raise RuleError(f"unknown rule '{kind}' (use {', '.join(KINDS)})")
    return rule


@dataclass
class RuleResult:
    rule: Rule
    file: str  # fs path, or WHOLE_TABLE
    checked: int | None  # rows looked at
    failing: int | None  # rows (or files/columns) breaking the rule
    passed: bool
    message: str = ""
    error: bool = False  # the rule itself could not run (bad SQL, unknown column)

    @property
    def status(self) -> str:
        if self.error:
            return "error in rule"
        if self.passed:
            return "pass"
        return "warn" if self.rule.severity == WARN else "fail"


@dataclass
class RulesReport:
    root: str
    rules: list[Rule]
    files: list[str]
    results: list[RuleResult] = field(default_factory=list)

    @property
    def failed(self) -> list[RuleResult]:
        return [r for r in self.results if r.status in ("fail", "error in rule")]

    @property
    def warnings(self) -> list[RuleResult]:
        return [r for r in self.results if r.status == "warn"]

    @property
    def ok(self) -> bool:
        return not self.failed

    def file_status(self) -> dict[str, str]:
        """Per file: pass / warn / fail."""
        out = {f: "pass" for f in self.files}
        for r in self.results:
            if r.file not in out:
                continue
            if r.status in ("fail", "error in rule"):
                out[r.file] = "fail"
            elif r.status == "warn" and out[r.file] == "pass":
                out[r.file] = "warn"
        return out

    def summary(self) -> str:
        fs = self.file_status()
        bad = sum(1 for v in fs.values() if v == "fail")
        warn = sum(1 for v in fs.values() if v == "warn")
        table_bad = [r for r in self.failed if r.file == WHOLE_TABLE]
        n = len(self.files)
        head = f"{len(self.rules)} rule(s) on {n:,} file(s): "
        if self.ok and not self.warnings:
            return head + "all passed."
        bits = []
        if bad:
            bits.append(f"{bad:,} file(s) failed")
        if warn:
            bits.append(f"{warn:,} with warnings only")
        if table_bad:
            bits.append(f"{len(table_bad)} table-wide failure(s)")
        if not bits:
            bits.append("table-wide warnings only")
        return head + ", ".join(bits) + "."


# --------------------------------------------------------------------- engine
class RuleRunner:
    """Runs rules over a source with DuckDB. :meth:`interrupt` cancels from another thread."""

    def __init__(self, source: Source, file_schemas: dict[str, set[str]] | None = None,
                 memory_limit: str = "512MB", threads: int | None = None):
        import duckdb

        self.source = source
        self.file_schemas = file_schemas or {}
        self.tmpdir = tempfile.mkdtemp(prefix="parquet-profiler-rules-")
        config = {"memory_limit": memory_limit, "temp_directory": self.tmpdir}
        if not threads and "memory" in source.protocols:
            threads = 1  # see ColumnProfiler: the memory filesystem shares file objects
        if threads:
            config["threads"] = int(threads)
        self.con = duckdb.connect(config=config)
        if not source.is_local:
            self.con.register_filesystem(source.fs)
        self.relation = source.scan_sql()
        self._by_url = {source.file_url(p): p for p in source.paths}
        self._lock = threading.Lock()
        self._active: set = set()
        self._cancelled = False

    def interrupt(self) -> None:
        self._cancelled = True
        with self._lock:
            curs = list(self._active)
        for c in curs:
            try:
                c.interrupt()
            except Exception:  # noqa: BLE001
                pass

    def close(self) -> None:
        self.interrupt()
        try:
            self.con.close()
        except Exception:  # noqa: BLE001
            pass
        import shutil

        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def _query(self, sql: str) -> list[tuple]:
        if self._cancelled:
            raise RuntimeError("Interrupted")
        cur = self.con.cursor()
        with self._lock:
            self._active.add(cur)
        try:
            return cur.execute(sql).fetchall()
        finally:
            with self._lock:
                self._active.discard(cur)
            cur.close()

    def _file(self, name) -> str:
        return self._by_url.get(name, name)

    # ------------------------------------------------------------------ run
    def run(self, rules: list[Rule], progress=None) -> RulesReport:
        files = self.source.paths
        report = RulesReport(self.source.url, rules, files)
        scan_rules = [r for r in rules if r.kind in ("not_null", "check", "null_pct", "rows")]
        unique_rules = [r for r in rules if r.kind == "unique"]
        for r in rules:
            if r.kind == "columns":
                report.results += self._columns(r, files)
        if scan_rules:
            if progress:
                progress("Checking rows…")
            report.results += self._scan(scan_rules)
        for i, r in enumerate(unique_rules, 1):
            if progress:
                progress(f"Checking uniqueness {i}/{len(unique_rules)}…")
            report.results += self._unique(r)
        order = {id(r): i for i, r in enumerate(rules)}
        report.results.sort(key=lambda x: (order[id(x.rule)], x.file == WHOLE_TABLE, x.file))
        return report

    def _columns(self, rule: Rule, files: list[str]) -> list[RuleResult]:
        out = []
        all_missing = 0
        for f in files:
            have = self.file_schemas.get(f)
            if have is None:
                have = set(self.source.partitions)
                try:
                    import pyarrow.parquet as pq

                    with self.source.open_file(f) as fh:
                        have |= set(pq.ParquetFile(fh).schema_arrow.names)
                except Exception as exc:  # noqa: BLE001
                    out.append(RuleResult(rule, f, None, None, False, str(exc), error=True))
                    continue
            missing = [c for c in rule.columns if c not in have]
            all_missing += bool(missing)
            out.append(RuleResult(rule, f, None, len(missing), not missing,
                                  f"missing: {', '.join(missing)}" if missing else "all present"))
        out.append(RuleResult(rule, WHOLE_TABLE, None, all_missing, all_missing == 0,
                              f"{all_missing:,} file(s) miss a column" if all_missing else "every file has them"))
        return out

    def _aggs(self, rule: Rule) -> list[str]:
        if rule.kind == "not_null":
            cond = " OR ".join(f"{_qi(c)} IS NULL" for c in rule.columns)
            return [f"count(*) FILTER (WHERE {cond})"]
        if rule.kind == "null_pct":
            return [f"count(*) FILTER (WHERE {_qi(rule.columns[0])} IS NULL)"]
        if rule.kind == "check":
            return [f"count(*) FILTER (WHERE NOT ({rule.expr}\n))"]
        return []  # rows: the count(*) every query has

    def _scan(self, rules: list[Rule]) -> list[RuleResult]:
        aggs, slots = [], []
        for r in rules:
            a = self._aggs(r)
            slots.append((r, len(aggs), len(a)))
            aggs += a
        sql = (f"SELECT filename, count(*) {''.join(', ' + a for a in aggs)} "
               f"FROM {self.relation} GROUP BY filename")
        try:
            rows = self._query(sql)
        except Exception as exc:  # noqa: BLE001
            if self._cancelled or "interrupt" in str(exc).lower():
                raise
            if len(rules) == 1:
                return [RuleResult(rules[0], WHOLE_TABLE, None, None, False, _first(exc), error=True)]
            out = []
            for r in rules:  # find the broken rule(s); the others still run
                out += self._scan([r])
            return out
        per_file = {self._file(row[0]): row for row in rows}
        out = []
        for r, start, n in slots:
            tot_rows = tot_fail = 0
            bad_files = 0
            for f in self.source.paths:
                row = per_file.get(f)
                count = int(row[1]) if row else 0
                fail = int(row[2 + start]) if (row and n) else 0
                res = self._judge(r, f, count, fail)
                bad_files += not res.passed
                tot_rows += count
                tot_fail += fail
                out.append(res)
            if r.kind == "rows":
                total = self._judge(r, WHOLE_TABLE, tot_rows, 0)
                total.message = f"{tot_rows:,} rows in total; {bad_files:,} file(s) outside the limit"
            else:
                total = self._judge(r, WHOLE_TABLE, tot_rows, tot_fail)
            out.append(total)
        return out

    @staticmethod
    def _judge(r: Rule, f: str, count: int, fail: int) -> RuleResult:
        if r.kind == "rows":
            ok = _OPS[r.op](count, r.value)
            return RuleResult(r, f, count, 0 if ok else 1, ok, f"{count:,} rows")
        if r.kind == "null_pct":
            pct = 100.0 * fail / count if count else 0.0
            ok = _OPS[r.op](pct, r.value)
            return RuleResult(r, f, count, fail, ok, f"{pct:.2f}% null")
        ok = fail == 0
        what = "null" if r.kind == "not_null" else "breaking it"
        return RuleResult(r, f, count, fail, ok, f"{fail:,} row(s) {what}" if fail else "")

    def _unique(self, rule: Rule) -> list[RuleResult]:
        cols = ", ".join(_qi(c) for c in rule.columns)
        try:
            per_file = self._query(
                f"SELECT filename, sum(c) - count(*), count(*) FROM (SELECT filename, {cols}, count(*) AS c "
                f"FROM {self.relation} GROUP BY ALL HAVING count(*) > 1) GROUP BY filename")
            counts = dict(self._query(f"SELECT filename, count(*) FROM {self.relation} GROUP BY filename"))
            whole = self._query(
                f"SELECT coalesce(sum(c) - count(*), 0), count(*) FROM (SELECT {cols}, count(*) AS c "
                f"FROM {self.relation} GROUP BY ALL HAVING count(*) > 1)")[0]
            examples = self._query(
                f"SELECT {cols}, count(*) AS c FROM {self.relation} GROUP BY ALL HAVING count(*) > 1 "
                f"ORDER BY c DESC LIMIT 3") if whole[0] else []
        except Exception as exc:  # noqa: BLE001
            if self._cancelled or "interrupt" in str(exc).lower():
                raise
            return [RuleResult(rule, WHOLE_TABLE, None, None, False, _first(exc), error=True)]
        dup = {self._file(r[0]): (int(r[1]), int(r[2])) for r in per_file}
        counts = {self._file(k): int(v) for k, v in counts.items()}
        out = []
        for f in self.source.paths:
            extra, keys = dup.get(f, (0, 0))
            out.append(RuleResult(rule, f, counts.get(f, 0), extra, extra == 0,
                                  f"{keys:,} repeated key(s), {extra:,} extra row(s)" if extra else ""))
        extra, keys = int(whole[0] or 0), int(whole[1] or 0)
        msg = ""
        if extra:
            ex = "; ".join(", ".join(repr(v) for v in e[:-1]) + f" ×{e[-1]}" for e in examples)
            msg = f"{keys:,} repeated key(s), {extra:,} extra row(s) across files. e.g. {ex}"
        out.append(RuleResult(rule, WHOLE_TABLE, sum(counts.values()), extra, extra == 0, msg))
        return out


def _first(exc: Exception) -> str:
    msg = str(exc).strip()
    return msg.splitlines()[0] if msg else type(exc).__name__


def run_rules(url: str, rules_text: str, storage_options: dict | None = None, as_of=None,
              memory_limit: str = "512MB") -> RulesReport:
    """Parse ``rules_text`` and run it on a file, folder, glob or table (command line helper)."""
    from .reader import ParquetReader
    from .source import resolve

    rules = parse_rules(rules_text)
    with ParquetReader(resolve(url, storage_options, as_of=as_of), cache_blocks=1) as reader:
        runner = RuleRunner(reader.source, file_schemas(reader), memory_limit)
        try:
            return runner.run(rules)
        finally:
            runner.close()


def file_schemas(reader) -> dict[str, set[str]]:
    """Column names each file offers (its own columns plus the partition columns)."""
    parts = set(reader.partition_types)
    return {p.path: set(p.columns) | parts for p in reader.parts}


def format_text(report: RulesReport, only_problems: bool = False) -> str:
    lines = [f"Quality rules: {report.root}", report.summary(), ""]
    for rule in report.rules:
        res = [r for r in report.results if r.rule is rule]
        whole = next((r for r in res if r.file == WHOLE_TABLE), None)
        files = [r for r in res if r.file != WHOLE_TABLE]
        bad = [r for r in files if not r.passed]
        status = whole.status.upper() if whole else ("FAIL" if bad else "PASS")
        if bad and status == "PASS":
            status = "WARN" if rule.severity == WARN else "FAIL"
        if only_problems and status == "PASS":
            continue
        lines.append(f"[{status}] {rule.text}")
        if whole and whole.message:
            lines.append(f"        whole table: {whole.message}")
        for r in bad[:20]:
            lines.append(f"        {r.status:5} {r.file}: {r.message}")
        if len(bad) > 20:
            lines.append(f"        … and {len(bad) - 20:,} more file(s)")
    return "\n".join(lines).rstrip()
