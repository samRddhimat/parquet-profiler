"""Save a profile as one self-contained HTML file (no scripts, no external files).

The page has a summary, a data-quality overview of every profiled column, one
section per column (metrics, histogram, top values, flags) and the row-group
table. Column colors are the same type colors the app uses, with separate
light and dark steps picked by the reader's system theme. Each histogram bar
shows its range and count on hover, and the same numbers are in a table below
it, so nothing depends on color or hover alone.
"""

from __future__ import annotations

import html
import re
from datetime import datetime
from typing import Any, Iterable

from .profile import INFO, WARNING, ColumnProfile, Histogram
from .rowgroups import RowGroupInfo
from .types import CATEGORIES, DARK, LABELS, LIGHT

# neutral inks and lines (light / dark)
_CSS = """
:root{--bg:#ffffff;--fg:#1d1d1f;--muted:#5f6368;--grid:#e7e7e7;--axis:#c2c2c2;--card:#f7f7f8;
--ring:rgba(11,11,11,.10);--warn:#fbb315;%(light)s}
@media (prefers-color-scheme: dark){:root{--bg:#191919;--fg:#ececec;--muted:#a3a3a3;--grid:#303030;
--axis:#474747;--card:#222222;--ring:rgba(255,255,255,.10);%(dark)s}}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--fg);font:14px/1.45 system-ui,-apple-system,"Segoe UI",Roboto,sans-serif}
main{max-width:1180px;margin:0 auto;padding:28px 24px 64px}
h1{font-size:24px;margin:0 0 4px}h2{font-size:18px;margin:36px 0 10px}h3{font-size:16px;margin:0}
.meta{color:var(--muted);margin:0 0 20px;word-break:break-all}
.tiles{display:flex;flex-wrap:wrap;gap:12px;margin:16px 0}
.tile{background:var(--card);border:1px solid var(--ring);border-radius:8px;padding:10px 14px;min-width:130px}
.tile b{display:block;font-size:20px;font-variant-numeric:tabular-nums}.tile span{color:var(--muted);font-size:12px}
table{border-collapse:collapse;width:100%%;font-variant-numeric:tabular-nums}
th,td{text-align:left;padding:5px 10px;border-bottom:1px solid var(--grid);vertical-align:top}
th{font-weight:600;color:var(--muted);font-size:12px}
td.n,th.n{text-align:right}
.dot{display:inline-block;width:10px;height:10px;border-radius:50%%;margin-right:6px;vertical-align:baseline}
.col{background:var(--card);border:1px solid var(--ring);border-radius:10px;padding:16px 18px;margin:16px 0}
.colhead{display:flex;align-items:baseline;gap:10px;flex-wrap:wrap}
.type{color:var(--muted);font-size:13px}
.grid{display:grid;grid-template-columns:minmax(240px,1fr) minmax(300px,1.6fr);gap:18px;margin-top:12px}
@media (max-width:760px){.grid{grid-template-columns:1fr}}
.flags{list-style:none;padding:0;margin:10px 0 0}.flags li{margin:2px 0}
.ic{display:inline-block;width:1.4em;text-align:center}.ic.warn{color:var(--warn)}.ic.info{color:var(--muted)}
.bar{height:10px;border-radius:0 4px 4px 0;display:inline-block;vertical-align:middle;min-width:1px}
td.barcell{width:38%%}
svg .b:hover{opacity:.75}
svg text{fill:var(--muted);font-size:11px}
details{margin-top:6px}summary{cursor:pointer;color:var(--muted);font-size:12px}
.muted{color:var(--muted)}
a{color:inherit}
@media print{.col{break-inside:avoid}details{display:none}}
"""


def _esc(x: Any) -> str:
    return html.escape("" if x is None else str(x), quote=True)


def _fmt(v: Any) -> str:
    if v is None:
        return "(null)"
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, int):
        return f"{v:,}"
    if isinstance(v, float):
        return f"{v:,.6f}".rstrip("0").rstrip(".") if abs(v) < 1e15 else f"{v:.6g}"
    if isinstance(v, datetime):
        return v.isoformat(sep=" ")
    if isinstance(v, (bytes, bytearray)):
        return v[:32].hex() + ("…" if len(v) > 32 else "")
    s = str(v)
    return s if len(s) <= 120 else s[:117] + "…"


def _anchor(name: str) -> str:
    return "col-" + re.sub(r"[^A-Za-z0-9_-]+", "-", name).strip("-")


def _dot(cat: str) -> str:
    return f'<span class="dot" style="background:var(--c-{cat})" aria-hidden="true"></span>'


def _flag_items(prof: ColumnProfile) -> str:
    items = []
    for f in sorted(prof.flags, key=lambda f: f.level != WARNING):
        icon = '<span class="ic warn" title="Warning">⚠</span>' if f.level == WARNING else \
            '<span class="ic info" title="Note">ℹ</span>'
        word = "Warning" if f.level == WARNING else "Note"
        items.append(f'<li>{icon}<span class="muted">{word}:</span> {_esc(f.message)}</li>')
    return f'<ul class="flags">{"".join(items)}</ul>' if items else ""


def histogram_svg(h: Histogram, category: str, width: int = 560, height: int = 170) -> str:
    """Inline SVG bar chart: thin bars with a 2px gap, rounded tops on a baseline, hover titles."""
    n = len(h.counts)
    if not n:
        return ""
    left, right, top, bottom = 44, 8, 8, 34
    pw, ph = width - left - right, height - top - bottom
    peak = max(h.counts) or 1
    slot = pw / n
    gap = 2 if slot > 4 else 0
    out = [f'<svg viewBox="0 0 {width} {height}" width="100%" role="img" '
           f'aria-label="Histogram, {n} bins, tallest bin {peak:,} rows">']
    # recessive grid: baseline plus the peak line
    for frac, label in ((0, "0"), (1, f"{peak:,}")):
        y = top + ph * (1 - frac)
        color = "var(--axis)" if frac == 0 else "var(--grid)"
        out.append(f'<line x1="{left}" x2="{width - right}" y1="{y:.1f}" y2="{y:.1f}" stroke="{color}" stroke-width="1"/>')
        out.append(f'<text x="{left - 6}" y="{y + 4:.1f}" text-anchor="end">{label}</text>')
    total = h.total or 1
    for i, c in enumerate(h.counts):
        bh = ph * c / peak
        x = left + i * slot + gap / 2
        w = max(slot - gap, 1)
        y = top + ph - bh
        r = min(4, w / 2, bh)
        tip = f"{h.label(i)}: {c:,} rows ({100 * c / total:.1f}%)"
        if c:
            # rounded top corners only; the bar sits flat on the baseline
            d = (f"M{x:.2f},{top + ph:.2f} V{y + r:.2f} Q{x:.2f},{y:.2f} {x + r:.2f},{y:.2f} "
                 f"H{x + w - r:.2f} Q{x + w:.2f},{y:.2f} {x + w:.2f},{y + r:.2f} V{top + ph:.2f} Z")
            out.append(f'<path class="b" d="{d}" fill="var(--c-{category})"><title>{_esc(tip)}</title></path>')
        # a full-height transparent hit target so thin or empty bins are easy to hover
        out.append(f'<rect x="{left + i * slot:.2f}" y="{top}" width="{slot:.2f}" height="{ph}" fill="transparent">'
                   f'<title>{_esc(tip)}</title></rect>')
    # first and last edge labels only
    first, last = h.label(0).split(" – ")[0].split("–")[0], h.label(n - 1)
    last = last.split(" – ")[-1] if " – " in last else last.split("–")[-1]
    out.append(f'<text x="{left}" y="{height - 12}">{_esc(first)}</text>')
    out.append(f'<text x="{width - right}" y="{height - 12}" text-anchor="end">{_esc(last)}</text>')
    what = {"value": "value", "time": "time", "length": "length"}[h.kind]
    out.append(f'<text x="{left + pw / 2:.1f}" y="{height - 12}" text-anchor="middle">{what}</text>')
    out.append("</svg>")
    return "".join(out)


def _histogram_block(prof: ColumnProfile) -> str:
    h = prof.histogram
    if h is None or not h.counts:
        return ""
    title = {"value": "Distribution", "time": "Distribution over time",
             "length": "Length distribution" if prof.category == "text" else "List length distribution"}[h.kind]
    rows = "".join(f"<tr><td>{_esc(h.label(i))}</td><td class='n'>{c:,}</td></tr>" for i, c in enumerate(h.counts))
    return (f"<h4 style='margin:0 0 4px'>{title}</h4>{histogram_svg(h, prof.category)}"
            f"<details><summary>Show the bins as a table</summary><table><tr><th>Bin</th><th class='n'>Rows</th></tr>"
            f"{rows}</table></details>")


def _top_block(prof: ColumnProfile) -> str:
    if not prof.top_values:
        return ""
    total = prof.rows or 1
    peak = max(c for _, c in prof.top_values) or 1
    rows = []
    for v, c in prof.top_values:
        rows.append(
            f"<tr><td>{_esc(_fmt(v))}</td><td class='n'>{c:,}</td><td class='n'>{100 * c / total:.2f}%</td>"
            f"<td class='barcell'><span class='bar' style='width:{100 * c / peak:.1f}%;"
            f"background:var(--c-{prof.category})'></span></td></tr>")
    shown = sum(c for _, c in prof.top_values)
    other = total - shown if prof.rows else 0
    if other > 0:
        rows.append(f"<tr><td class='muted'>all other values</td><td class='n'>{other:,}</td>"
                    f"<td class='n'>{100 * other / total:.2f}%</td><td></td></tr>")
    return (f"<h4 style='margin:14px 0 4px'>Most common values</h4><table><tr><th>Value</th><th class='n'>Rows</th>"
            f"<th class='n'>Share</th><th></th></tr>{''.join(rows)}</table>")


def _metrics_table(prof: ColumnProfile) -> str:
    rows = "".join(f"<tr><td>{_esc(k)}</td><td class='n'>{_esc(_fmt(v))}</td></tr>"
                   for k, v in prof.metrics.items() if k != "Flags")
    return f"<table><tr><th>Metric</th><th class='n'>Value</th></tr>{rows}</table>"


def _column_section(prof: ColumnProfile) -> str:
    return (f'<section class="col" id="{_anchor(prof.column)}"><div class="colhead">{_dot(prof.category)}'
            f'<h3>{_esc(prof.column)}</h3><span class="type">{_esc(LABELS.get(prof.category, ""))} · '
            f'{_esc(prof.dtype)}</span></div>{_flag_items(prof)}'
            f'<div class="grid"><div>{_metrics_table(prof)}</div><div>{_histogram_block(prof)}{_top_block(prof)}'
            f'</div></div></section>')


def _overview(profiles: list[ColumnProfile]) -> str:
    rows = []
    for p in profiles:
        warn = "; ".join(f.message for f in p.warnings)
        cell = f'<span class="ic warn">⚠</span>{_esc(warn)}' if warn else '<span class="muted">none</span>'
        d = p.metrics.get("Distinct (approx.)")
        rows.append(
            f"<tr><td>{_dot(p.category)}<a href='#{_anchor(p.column)}'>{_esc(p.column)}</a></td>"
            f"<td>{_esc(LABELS.get(p.category, ''))}</td><td class='n'>{p.metrics.get('Null %', 0):.2f}%</td>"
            f"<td class='n'>{'' if d is None else f'{d:,}'}</td><td>{cell}</td></tr>")
    return (f"<table><tr><th>Column</th><th>Type</th><th class='n'>Nulls</th><th class='n'>Distinct (approx.)</th>"
            f"<th>Warnings</th></tr>{''.join(rows)}</table>")


def _row_groups(infos: list[RowGroupInfo], limit: int = 2000) -> str:
    if not infos:
        return ""
    peak = max(i.compressed for i in infos) or 1
    rows = []
    for i in infos[:limit]:
        ratio = f"{i.ratio:.1f}×" if i.ratio else ""
        rows.append(
            f"<tr><td class='n'>{i.index}</td><td class='n'>{i.first_row:,}</td><td class='n'>{i.rows:,}</td>"
            f"<td class='n'>{_hb(i.compressed)}</td><td class='n'>{_hb(i.uncompressed)}</td><td class='n'>{ratio}</td>"
            f"<td class='barcell'><span class='bar' style='width:{100 * i.compressed / peak:.1f}%;"
            f"background:var(--axis)'></span></td></tr>")
    more = f"<p class='muted'>Showing the first {limit:,} of {len(infos):,} row groups.</p>" if len(infos) > limit else ""
    return (f"<table><tr><th class='n'>Row group</th><th class='n'>First row</th><th class='n'>Rows</th>"
            f"<th class='n'>Compressed</th><th class='n'>Uncompressed</th><th class='n'>Ratio</th><th>Size</th></tr>"
            f"{''.join(rows)}</table>{more}")


def _skew_section(sk) -> str:
    from .skew import format_key

    scope = f" · rows matching <code>{_esc(sk.where)}</code>" if sk.where else ""
    flags = []
    for f in sorted(sk.flags, key=lambda f: f.level != WARNING):
        icon = '<span class="ic warn">⚠</span>' if f.level == WARNING else '<span class="ic info">ℹ</span>'
        word = "Warning" if f.level == WARNING else "Note"
        flags.append(f'<li>{icon}<span class="muted">{word}:</span> {_esc(f.message)}</li>')
    summary = "".join(f"<tr><td>{_esc(k)}</td><td class='n'>{_esc(_fmt(v))}</td></tr>" for k, v in sk.summary().items())
    peak = sk.top_keys[0][1] if sk.top_keys else 1
    total = sk.rows or 1
    cum = 0
    top = []
    for key, c in sk.top_keys:
        cum += c
        cells = "".join(f"<td>{_esc(_fmt(v))}</td>" for v in key)
        top.append(f"<tr>{cells}<td class='n'>{c:,}</td><td class='n'>{100 * c / total:.2f}%</td>"
                   f"<td class='n'>{100 * cum / total:.2f}%</td><td class='barcell'><span class='bar' "
                   f"style='width:{100 * c / peak:.1f}%;background:var(--axis)' title='{_esc(format_key(key))}'>"
                   f"</span></td></tr>")
    heads = "".join(f"<th>{_esc(c)}</th>" for c in sk.columns)
    bpeak = max((b.rows for b in sk.bands), default=1) or 1
    bands = "".join(
        f"<tr><td>{_esc(b.label)}</td><td class='n'>{b.keys:,}</td><td class='n'>{b.rows:,}</td>"
        f"<td class='n'>{100 * b.rows / total:.2f}%</td><td class='barcell'><span class='bar' "
        f"style='width:{100 * b.rows / bpeak:.1f}%;background:var(--axis)'></span></td></tr>" for b in sk.bands)
    return (f'<section class="col"><div class="colhead"><h3>Key: {_esc(sk.key_label)}</h3>'
            f'<span class="type">{len(sk.columns)} column{"s" if len(sk.columns) > 1 else ""}{scope}</span></div>'
            f'<ul class="flags">{"".join(flags)}</ul><div class="grid"><div><table><tr><th>Measure</th>'
            f'<th class="n">Value</th></tr>{summary}</table>'
            f'<h4 style="margin:14px 0 4px">Rows per key</h4><table><tr><th>Rows per key</th><th class="n">Keys</th>'
            f'<th class="n">Rows</th><th class="n">Share</th><th></th></tr>{bands}</table></div>'
            f'<div><h4 style="margin:0 0 4px">Heaviest keys</h4><table><tr>{heads}<th class="n">Rows</th>'
            f'<th class="n">Share</th><th class="n">Cumulative</th><th></th></tr>{"".join(top)}</table></div></div>'
            f'</section>')


def _hb(n: int) -> str:
    from .stats import human_bytes

    return human_bytes(n)


def build_report(title: str, source: str, profiles: Iterable[ColumnProfile], *,
                 summary: dict[str, Any] | None = None, row_groups: list[RowGroupInfo] | None = None,
                 where: str = "", version: str = "", generated: datetime | None = None,
                 skew: list | None = None) -> str:
    """Return the report as an HTML string. ``skew`` is a list of :class:`~.skew.KeySkew` results to include."""
    profiles = list(profiles)
    generated = generated or datetime.now()
    light = "".join(f"--c-{k}:{LIGHT[k]};" for k, _ in CATEGORIES)
    dark = "".join(f"--c-{k}:{DARK[k]};" for k, _ in CATEGORIES)
    css = _CSS % {"light": light, "dark": dark}
    rows = profiles[0].rows if profiles else (skew[0].rows if skew else 0)
    n_warn = sum(len(p.warnings) for p in profiles)
    cols_warn = sum(1 for p in profiles if p.warnings)
    scope = f"Rows matching <code>{_esc(where)}</code>" if where else "Whole file"
    tiles = [(f"{rows:,}", "rows profiled" if where else "rows"), (f"{len(profiles):,}", "columns profiled"),
             (f"{n_warn:,}", f"warnings in {cols_warn:,} columns")]
    if summary:
        for k in ("Row groups", "File size"):
            if k in summary:
                v = summary[k]
                tiles.append((f"{v:,}" if isinstance(v, int) else _esc(v), k.lower()))
    tile_html = "".join(f'<div class="tile"><b>{v}</b><span>{_esc(lbl)}</span></div>' for v, lbl in tiles)
    file_rows = ""
    if summary:
        file_rows = "<h2>File</h2><table>" + "".join(
            f"<tr><td>{_esc(k)}</td><td>{_esc(f'{v:,}' if isinstance(v, int) else v)}</td></tr>"
            for k, v in summary.items()) + "</table>"
    rg = f"<h2>Row groups</h2>{_row_groups(row_groups)}" if row_groups else ""
    legend = " ".join(f"{_dot(k)}{_esc(lbl)}" for k, lbl in CATEGORIES
                      if any(p.category == k for p in profiles))
    footer_note = ("Distinct counts and percentiles are approximate (HyperLogLog and t-digest). "
                   "Columns marked 'footer statistics' were answered from Parquet metadata without reading data.")
    return f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="color-scheme" content="light dark"><title>{_esc(title)}</title><style>{css}</style></head>
<body><main>
<h1>{_esc(title)}</h1>
<p class="meta">{_esc(source)}<br>{scope} · generated {generated.strftime('%Y-%m-%d %H:%M')}
{(' · Parquet Profiler ' + _esc(version)) if version else ''}</p>
<div class="tiles">{tile_html}</div>
<h2>Data quality overview</h2>
<p class="muted">{legend}</p>
{_overview(profiles)}
{('<h2>Key skew</h2>' + ''.join(_skew_section(k) for k in skew)) if skew else ''}
<h2>Columns</h2>
{''.join(_column_section(p) for p in profiles)}
{rg}
{file_rows}
<p class="muted" style="margin-top:28px">{_esc(footer_note)}</p>
</main></body></html>
"""


def write_report(path: str, *args, **kwargs) -> str:
    """Build the report and write it to ``path`` (UTF-8). Returns the path."""
    text = build_report(*args, **kwargs)
    with open(path, "w", encoding="utf-8") as f:
        f.write(text)
    return path


__all__ = ["build_report", "write_report", "histogram_svg", "INFO", "WARNING"]
