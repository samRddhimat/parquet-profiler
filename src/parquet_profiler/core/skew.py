"""Key skew: do a few keys hold a big share of the rows?

When data is grouped, joined or partitioned by a key (Spark, Dask, a database
shuffle, ...), all rows with the same key go to the same task. If a handful of
keys hold most of the rows, those tasks run far longer than the rest. This
module finds such keys for one column or a combination of columns.

It runs two streaming DuckDB queries over the file (or the rows matching a
filter), reading only the key columns:

1. ``GROUP BY`` the key and count rows per key, then summarise those counts:
   number of keys, heaviest key, average, how many rows the top 1% of keys hold,
   rows whose key is null, and how many keys fall in each size band
   (1, 2–9, 10–99, …). The per-key counts can be millions of rows themselves;
   DuckDB keeps them under ``memory_limit`` and spills the rest to disk.
2. The ``top_n`` heaviest keys with their counts (a top-N, not a full sort).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from .profile import INFO, WARNING, QualityFlag, quote_ident

if TYPE_CHECKING:
    from .profile import ColumnProfiler

# thresholds for the warnings
HEAVY_KEY_SHARE = 0.05  # one key with at least 5% of the rows ...
HEAVY_KEY_RATIO = 10.0  # ... and at least 10x the average key is a "heavy key"
TOP_PERCENT_SHARE = 0.5  # the top 1% of keys holding half the rows or more is "skewed"
MIN_KEYS_FOR_PERCENT = 100  # the top-1% rule needs at least this many keys to mean something
NULL_KEY_SHARE = 0.05  # rows with a null key: they all land in one group
FEW_KEYS = 16  # fewer distinct keys than this limits parallelism


@dataclass
class KeyBand:
    """Keys whose row count falls in ``[low, high]``, e.g. keys seen 10 to 99 times."""

    low: int
    high: int
    keys: int
    rows: int

    @property
    def label(self) -> str:
        return f"{self.low:,}" if self.low == self.high else f"{self.low:,}–{self.high:,}"


@dataclass
class KeySkew:
    columns: list[str]
    where: str = ""
    rows: int = 0
    keys: int = 0  # distinct keys (exact), a null key counts as one key
    max_count: int = 0
    top_keys: list[tuple[tuple, int]] = field(default_factory=list)  # ((value, ...), rows)
    top_percent_keys: int = 0  # how many keys make up the top 1%
    top_percent_rows: int = 0  # rows held by them
    top_percent_min: int = 0  # smallest count among them (the 99th percentile of key sizes)
    null_key_rows: int = 0  # rows where any key column is null
    single_keys: int = 0  # keys that appear exactly once
    bands: list[KeyBand] = field(default_factory=list)
    flags: list[QualityFlag] = field(default_factory=list)

    @property
    def mean_count(self) -> float:
        return self.rows / self.keys if self.keys else 0.0

    @property
    def skew_ratio(self) -> float:
        """Heaviest key's rows divided by the average rows per key (1.0 = perfectly even)."""
        return self.max_count / self.mean_count if self.mean_count else 0.0

    @property
    def top_share(self) -> float:
        return self.max_count / self.rows if self.rows else 0.0

    @property
    def top_percent_share(self) -> float:
        return self.top_percent_rows / self.rows if self.rows else 0.0

    @property
    def key_label(self) -> str:
        return " + ".join(self.columns)

    @property
    def warnings(self) -> list[QualityFlag]:
        return [f for f in self.flags if f.level == WARNING]

    def summary(self) -> dict[str, Any]:
        """The headline numbers, in display order."""
        out: dict[str, Any] = {
            "Rows": self.rows,
            "Distinct keys": self.keys,
            "Average rows per key": round(self.mean_count, 2),
            "Heaviest key rows": self.max_count,
            "Heaviest key share %": round(100 * self.top_share, 3),
            "Skew ratio (heaviest / average)": round(self.skew_ratio, 1),
            f"Top 1% of keys ({self.top_percent_keys:,}) hold %": round(100 * self.top_percent_share, 2),
            "99th percentile rows per key": self.top_percent_min,
            "Rows with a null key": self.null_key_rows,
            "Keys seen once": self.single_keys,
        }
        return out


def format_key(key: tuple) -> str:
    return " · ".join("(null)" if v is None else str(v) for v in key)


def _band(b: int) -> tuple[int, int]:
    """Band ``b`` holds keys seen 10**b to 10**(b+1) - 1 times (band 0: 1 to 9 times)."""
    return (1, 9) if b <= 0 else (10**b, 10 ** (b + 1) - 1)


def analyze(profiler: "ColumnProfiler", columns: list[str], top_n: int = 20, where: str = "") -> KeySkew:
    """Measure key skew for ``columns`` (one or more top-level columns). Blocking; cancel with interrupt()."""
    from .profile import _check_where

    columns = [c for c in columns if c]
    if not columns:
        raise ValueError("Choose at least one key column")
    where = (where or "").strip()
    if where:
        _check_where(where, profiler.relation)
    src = profiler._from(where)
    keys = ", ".join(quote_ident(c) for c in columns)
    is_null = " OR ".join(f"{quote_ident(c)} IS NULL" for c in columns)
    res = KeySkew(columns=list(columns), where=where)

    # 1) counts per key, summarised by size band (1, 2-9, 10-99, ...): a few dozen rows at most
    per_key = f"SELECT count(*) AS c, max(CASE WHEN {is_null} THEN 1 ELSE 0 END) AS null_key FROM {src} GROUP BY {keys}"
    ranked = (f"SELECT c, null_key, row_number() OVER (ORDER BY c DESC) AS rn, "
              f"greatest(1, ceil(0.01 * count(*) OVER ()))::BIGINT AS k FROM ({per_key})")
    sql = (f"SELECT floor(log10(c))::INTEGER AS b, count(*) AS keys, sum(c) AS rows, "
           f"max(c) AS maxc, count(*) FILTER (WHERE rn <= k) AS tk, sum(c) FILTER (WHERE rn <= k) AS tr, "
           f"min(c) FILTER (WHERE rn <= k) AS tmin, sum(c) FILTER (WHERE null_key = 1) AS nr, "
           f"count(*) FILTER (WHERE c = 1) AS singles FROM ({ranked}) GROUP BY 1 ORDER BY 1")
    rows = profiler._query(sql)
    tmins = []
    for b, nkeys, nrows, maxc, tk, tr, tmin, nr, singles in rows:
        res.keys += int(nkeys)
        res.rows += int(nrows or 0)
        res.max_count = max(res.max_count, int(maxc or 0))
        res.top_percent_keys += int(tk or 0)
        res.top_percent_rows += int(tr or 0)
        if tmin is not None:
            tmins.append(int(tmin))
        res.null_key_rows += int(nr or 0)
        res.single_keys += int(singles or 0)
        lo, hi = _band(int(b))
        res.bands.append(KeyBand(lo, hi, int(nkeys), int(nrows or 0)))
    res.top_percent_min = min(tmins) if tmins else 0
    res.bands = _split_first_band(res.bands, res.single_keys)

    # 2) the heaviest keys
    if top_n > 0 and res.rows:
        cols = ", ".join(quote_ident(c) for c in columns)
        res.top_keys = [
            (tuple(r[:-1]), int(r[-1]))
            for r in profiler._query(
                f"SELECT {cols}, count(*) AS c FROM {src} GROUP BY {keys} ORDER BY c DESC, {keys} LIMIT {int(top_n)}")
        ]
    res.flags = skew_flags(res)
    return res


def _split_first_band(bands: list[KeyBand], singles: int) -> list[KeyBand]:
    """Band 0 holds counts 1..9; split it into "1" and "2–9" for a clearer picture."""
    out = []
    for band in bands:
        if band.low == 1:
            rest_keys = band.keys - singles
            if singles:
                out.append(KeyBand(1, 1, singles, singles))
            if rest_keys:
                out.append(KeyBand(2, 9, rest_keys, band.rows - singles))
        else:
            out.append(band)
    return out


def skew_flags(s: KeySkew) -> list[QualityFlag]:
    flags: list[QualityFlag] = []
    if not s.rows:
        return [QualityFlag(INFO, "no_rows", "No rows" + (" match the filter" if s.where else ""))]
    # the heaviest key that isn't null (null keys get their own warning below)
    heavy = next(((k, c) for k, c in s.top_keys if None not in k), None)
    if heavy and s.mean_count:
        share, ratio = heavy[1] / s.rows, heavy[1] / s.mean_count
        if share >= HEAVY_KEY_SHARE and ratio >= HEAVY_KEY_RATIO:
            flags.append(QualityFlag(
                WARNING, "heavy_key",
                f"Heavy key: {format_key(heavy[0])} holds {share:.1%} of rows ({ratio:,.0f}× the average key)"))
    if s.keys >= MIN_KEYS_FOR_PERCENT and s.top_percent_share >= TOP_PERCENT_SHARE:
        flags.append(QualityFlag(
            WARNING, "top_percent",
            f"Skewed: the top 1% of keys ({s.top_percent_keys:,}) hold {s.top_percent_share:.1%} of rows"))
    if s.null_key_rows / s.rows >= NULL_KEY_SHARE:
        flags.append(QualityFlag(
            WARNING, "null_key",
            f"{s.null_key_rows / s.rows:.1%} of rows have a null key; they all fall into one group"))
    if s.keys < FEW_KEYS and s.rows > s.keys:
        flags.append(QualityFlag(
            INFO, "few_keys", f"Only {s.keys:,} distinct keys: at most {s.keys:,} tasks can work in parallel"))
    if not any(f.code in ("heavy_key", "top_percent", "null_key") for f in flags) and s.skew_ratio >= HEAVY_KEY_RATIO:
        flags.append(QualityFlag(
            INFO, "uneven", f"Uneven: the heaviest key ({format_key(s.top_keys[0][0]) if s.top_keys else '?'}) "
                            f"has {s.skew_ratio:,.0f}× the average, but only {s.top_share:.2%} of rows"))
    if not flags:
        flags.append(QualityFlag(INFO, "even", "Keys are evenly spread"
                                 if s.skew_ratio < 3 else "No heavy keys found"))
    return flags


__all__ = ["KeySkew", "KeyBand", "analyze", "skew_flags", "format_key"]
