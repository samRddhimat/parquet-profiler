"""Write-side advice: how the files should be written to be smaller and faster to read.

The advice comes from what the app can measure cheaply:

* the footers (row group sizes, codecs, encodings, min/max statistics),
* the file listing (file sizes, partitions),
* a sample of rows (100,000 by default) re-encoded in memory to *measure* what
  zstd or dictionary encoding would save, instead of guessing,
* and, only for data over 1 GB that isn't partitioned yet, one DuckDB pass
  counting the (approximate) distinct values of a few partition candidates.

Every tip carries ready-to-use code for PyArrow, DuckDB and Spark, and the
advice ends with one *rewrite recipe* applying all tips at once. For Delta Lake
and Iceberg tables the code uses the table's own commands (OPTIMIZE / ZORDER,
rewrite_data_files, table properties) instead of rewriting plain files.
"""

from __future__ import annotations

import io
import math
from dataclasses import dataclass, field
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .deletes import drop_deleted
from .partitions import analyze as analyze_partitions
from .stats import footer_column_stats, human_bytes

MB = 1024 * 1024
GB = 1024 * MB
TARGET_RG_BYTES = 128 * MB  # compressed row group size most engines like
TARGET_FILE_BYTES = 256 * MB
SMALL_RG_BYTES = 16 * MB  # row groups below this (on average) are too small...
SMALL_DATA_BYTES = 64 * MB  # ...unless the whole data is this small anyway
SMALL_FILE_DATA_BYTES = 32 * MB  # below this many small files don't matter
MIN_PARTITION_BYTES = 256 * MB  # a suggested partition column must give partitions at least this big
SAMPLE_ROWS = 100_000
TOOLS = ("PyArrow", "DuckDB", "Spark")

IMPORTANT = "important"
SUGGEST = "suggest"
OK = "ok"
LEVEL_ORDER = {IMPORTANT: 0, SUGGEST: 1, OK: 2}

_CODEC_NAMES = {"SNAPPY": "snappy", "GZIP": "gzip", "ZSTD": "zstd", "LZ4": "lz4", "LZ4_RAW": "lz4",
                "BROTLI": "brotli", "UNCOMPRESSED": "none", "LZO": "lzo"}
_DICT_ENCODINGS = {"PLAIN_DICTIONARY", "RLE_DICTIONARY"}


@dataclass
class Tip:
    key: str  # row_groups, compression, sort, partition, dictionary, files, statistics
    level: str  # IMPORTANT, SUGGEST or OK
    title: str
    why: str
    settings: dict[str, Any] = field(default_factory=dict)  # what the rewrite should change
    code: dict[str, str] = field(default_factory=dict)  # tool -> code


@dataclass
class Advice:
    source: str
    facts: dict[str, str]
    tips: list[Tip]
    recipe: dict[str, str] = field(default_factory=dict)

    @property
    def actionable(self) -> list[Tip]:
        return [t for t in self.tips if t.level != OK]

    def summary(self) -> str:
        imp = sum(t.level == IMPORTANT for t in self.tips)
        sug = sum(t.level == SUGGEST for t in self.tips)
        if not imp and not sug:
            return "The files are written well: nothing to change."
        bits = []
        if imp:
            bits.append(f"{imp} important")
        if sug:
            bits.append(f"{sug} suggested")
        return f"{' and '.join(bits)} change(s). The rewrite recipe applies them all at once."


# ---------------------------------------------------------------- measuring
def _sample(reader, rows: int) -> pa.Table | None:
    """Up to ``rows`` rows of the files' own columns, from the first files (reads a few row groups)."""
    out, have = [], 0
    for part in reader.parts:
        if have >= rows:
            break
        with reader.source.open_file(part.path) as fh:
            pf = pq.ParquetFile(fh, metadata=part.metadata)
            cols = [c for c in reader.file_schema.names if c in part.columns]
            file_row = 0
            for batch in pf.iter_batches(batch_size=min(rows, 65_536), columns=cols, use_threads=False):
                first, file_row = file_row, file_row + batch.num_rows
                batch = drop_deleted(batch, part.deleted, first)
                tbl = pa.Table.from_batches([batch])
                out.append(tbl.select([c for c in cols]))
                have += batch.num_rows
                if have >= rows:
                    break
    if not out:
        return None
    try:
        return pa.concat_tables(out, promote_options="permissive").slice(0, rows)
    except (pa.ArrowInvalid, pa.ArrowTypeError):
        return out[0]


def _encoded_size(tbl: pa.Table, **opts) -> int:
    buf = io.BytesIO()
    pq.write_table(tbl, buf, **opts)
    return buf.tell()


def _main_codec(md) -> tuple[str, dict[str, int]]:
    by: dict[str, int] = {}
    for i in range(md.num_row_groups):
        rg = md.row_group(i)
        for c in range(rg.num_columns):
            ch = rg.column(c)
            codec = str(getattr(ch, "compression", "UNCOMPRESSED")).upper()
            if codec in ("N/A", ""):
                continue
            by[codec] = by.get(codec, 0) + int(ch.total_compressed_size)
    main = max(by, key=by.get) if by else "UNCOMPRESSED"
    return main, by


def _is_temporal(t: pa.DataType) -> bool:
    return pa.types.is_timestamp(t) or pa.types.is_date(t)


def _orderable(t: pa.DataType) -> bool:
    return (pa.types.is_integer(t) or pa.types.is_floating(t) or pa.types.is_decimal(t) or _is_temporal(t)
            or pa.types.is_string(t) or pa.types.is_large_string(t))


def _overlap(ranges: list[tuple[Any, Any]]) -> tuple[float, bool] | None:
    """(mean width of a row group's [min, max] as a share of the whole range, sorted?) via ranks.

    A width near 1 means every row group spans almost all values, so a filter on
    the column can't skip any; near 0 means groups are narrow and skippable.
    """
    if len(ranges) < 2:
        return None
    try:
        values = sorted({v for r in ranges for v in r})
    except TypeError:
        return None
    if len(values) < 2:
        return None
    rank = {v: i for i, v in enumerate(values)}
    span = len(values) - 1
    widths = [(rank[hi] - rank[lo]) / span for lo, hi in ranges]
    is_sorted = all(ranges[i][1] <= ranges[i + 1][0] for i in range(len(ranges) - 1))
    return sum(widths) / len(widths), is_sorted


def _ranges(md, leaf: int) -> list[tuple[Any, Any]] | None:
    out = []
    for i in range(md.num_row_groups):
        st = md.row_group(i).column(leaf).statistics
        if st is None or not st.has_min_max:
            return None
        try:
            out.append((st.min, st.max))
        except Exception:  # noqa: BLE001 - undecodable logical type
            return None
    return out


# ------------------------------------------------------------------ advise
def advise(reader, sample_rows: int = SAMPLE_ROWS, partition_min_bytes: int = 1 * GB,
           distinct_counter=None) -> Advice:
    """Look at an open file, folder or table and return tips for writing it better.

    ``distinct_counter(columns) -> {column: approx distinct}`` is used for the
    partition-column check on big unpartitioned data (the app passes a DuckDB
    one); without it the sample's distinct counts are scaled up.
    """
    src = reader.source
    md = reader.metadata
    rows = reader.num_rows
    sizes = [s for s in (src.file_sizes or []) if s is not None]
    total = int(sum(sizes)) if sizes and len(sizes) == reader.num_files else \
        sum(md.row_group(i).total_byte_size for i in range(md.num_row_groups))
    rg_sizes = []
    for i in range(md.num_row_groups):
        rg = md.row_group(i)
        rg_sizes.append(sum(rg.column(c).total_compressed_size for c in range(rg.num_columns)))
    n_rg = len(rg_sizes)
    avg_rg = sum(rg_sizes) / n_rg if n_rg else 0
    bytes_per_row = (sum(rg_sizes) / rows) if rows else 0
    codec, codecs = _main_codec(md)
    footer = {s.path: s for s in footer_column_stats(md)}
    sample = _sample(reader, sample_rows) if rows else None

    facts = {
        "Rows": f"{rows:,}",
        "Files": f"{reader.num_files:,}",
        "Size": human_bytes(total),
        "Row groups": f"{n_rg:,} (average {human_bytes(avg_rg)} compressed, {rows // max(1, n_rg):,} rows)",
        "Compression": ", ".join(f"{_CODEC_NAMES.get(k, k.lower())} {100 * v / max(1, sum(codecs.values())):.0f}%"
                                 for k, v in sorted(codecs.items(), key=lambda kv: -kv[1])) or "none",
        "Sample used": f"{sample.num_rows:,} rows" if sample is not None else "none",
    }
    if src.table is not None:
        facts["Table"] = src.table.label
    tips: list[Tip] = []
    ctx = _Context(reader, total, rows)

    # ---- row groups
    rg_rows_target = _round_rows(TARGET_RG_BYTES / bytes_per_row) if bytes_per_row else 1_000_000
    biggest_file_single = max((p.metadata.row_group(0).total_byte_size for p in reader.parts
                               if p.metadata.num_row_groups == 1), default=0)
    if n_rg >= 2 and avg_rg < SMALL_RG_BYTES and total > SMALL_DATA_BYTES:
        tips.append(Tip("row_groups", IMPORTANT, f"Row groups are small ({human_bytes(avg_rg)} on average)",
                        f"{n_rg:,} row groups of about {rows // n_rg:,} rows. Every row group costs a seek and its "
                        f"own metadata; readers work best with about 128 MB per group, here about "
                        f"{rg_rows_target:,} rows.", {"row_group_rows": rg_rows_target}))
    elif biggest_file_single > 512 * MB:
        tips.append(Tip("row_groups", IMPORTANT, "A large file is one single row group",
                        f"A file of {human_bytes(biggest_file_single)} uncompressed has only one row group, so "
                        "engines can't read it in parallel and filters can't skip parts of it. Aim for about "
                        f"{rg_rows_target:,} rows per group.", {"row_group_rows": rg_rows_target}))
    elif avg_rg > 1 * GB:
        tips.append(Tip("row_groups", SUGGEST, f"Row groups are very large ({human_bytes(avg_rg)})",
                        "Readers must hold a whole row group's column chunks in memory; about 128 MB is safer. "
                        f"Here that is about {rg_rows_target:,} rows.", {"row_group_rows": rg_rows_target}))
    else:
        why = (f"{n_rg:,} row group(s) averaging {human_bytes(avg_rg)}." +
               (" The data is small, so row group size hardly matters." if total <= SMALL_DATA_BYTES else ""))
        tips.append(Tip("row_groups", OK, "Row group size is fine", why))

    # ---- compression
    codec_name = _CODEC_NAMES.get(codec, codec.lower())
    if sample is not None and sample.num_rows:
        cur_opts = {"compression": codec_name if codec_name not in ("lzo",) else "snappy"}
        try:
            cur = _encoded_size(sample, **cur_opts)
            zstd = _encoded_size(sample, compression="zstd")
        except Exception:  # noqa: BLE001 - e.g. a codec this pyarrow lacks
            cur = zstd = 0
        saving = 1 - zstd / cur if cur else 0
        if codec_name == "zstd":
            tips.append(Tip("compression", OK, "Already compressed with zstd", "zstd is a good default."))
        elif saving >= 0.10:
            level = IMPORTANT if codec_name == "none" or saving >= 0.3 else SUGGEST
            tips.append(Tip("compression", level, f"zstd would make it about {saving:.0%} smaller",
                            f"Mostly {codec_name} now. Re-encoding {sample.num_rows:,} sample rows with zstd took "
                            f"{human_bytes(zstd)} instead of {human_bytes(cur)}; for the whole data that is roughly "
                            f"{human_bytes(total * saving)} less to store and read. zstd decompresses about as fast "
                            "as snappy.", {"compression": "zstd"}))
        else:
            tips.append(Tip("compression", OK, f"Compression ({codec_name}) is fine",
                            f"zstd would save only {max(0.0, saving):.0%} on a sample."))

    # ---- dictionary encoding
    dict_cols, dict_saving = [], 0
    if sample is not None and sample.num_rows:
        for name in sample.column_names:
            col = sample.column(name)
            t = col.type
            if not (pa.types.is_string(t) or pa.types.is_large_string(t) or pa.types.is_binary(t)):
                continue
            fs = footer.get(name)
            encs = set((fs.encodings if fs else "").replace(" ", "").split(","))
            if encs & _DICT_ENCODINGS:
                continue
            nonnull = len(col) - col.null_count
            if nonnull < 100:
                continue
            distinct = len(pc.unique(col.drop_null()))
            if distinct / nonnull > 0.2:
                continue
            one = sample.select([name])
            plain = _encoded_size(one, compression="zstd", use_dictionary=False)
            dic = _encoded_size(one, compression="zstd", use_dictionary=True)
            if plain and 1 - dic / plain >= 0.2:
                dict_cols.append(name)
                dict_saving += plain - dic
    if dict_cols:
        names = ", ".join(f"`{c}`" for c in dict_cols)
        tips.append(Tip("dictionary", SUGGEST, f"Dictionary encoding for {names}",
                        f"{'These columns repeat a few values but are' if len(dict_cols) > 1 else 'This column repeats a few values but is'} "
                        "written without a dictionary. With one, the sample shrank by "
                        f"{human_bytes(dict_saving)}; reading and filtering get faster too.",
                        {"dictionary": dict_cols}))

    # ---- statistics
    no_stats = [p for p, s in footer.items() if "." not in p and s.min is None and s.max is None
                and (s.null_count is None) and p in reader.all_columns]
    if no_stats:
        tips.append(Tip("statistics", SUGGEST, "Min/max statistics are missing",
                        f"{len(no_stats)} column(s) ({', '.join(no_stats[:5])}{'…' if len(no_stats) > 5 else ''}) "
                        "have no statistics in the footer, so no reader can skip row groups by them. Write them "
                        "(the default in PyArrow, DuckDB and Spark).", {"statistics": True}))

    # ---- sort order (needs at least two row groups to measure)
    sort_tip = _sort_tip(reader, md, sample, n_rg)
    if sort_tip:
        tips.append(sort_tip)

    # ---- files and partitions
    tips += _file_and_partition_tips(reader, ctx, sample, partition_min_bytes, distinct_counter)

    tips.sort(key=lambda t: LEVEL_ORDER[t.level])
    for t in tips:
        if t.level != OK:
            t.code = {tool: render(tool, ctx, t.settings, only=t.key) for tool in TOOLS}
    combined: dict[str, Any] = {}
    for t in tips:
        if t.level != OK:
            combined.update(t.settings)
    advice = Advice(src.url, facts, tips)
    if combined:
        advice.recipe = {tool: render(tool, ctx, combined) for tool in TOOLS}
    return advice


def _round_rows(n: float) -> int:
    n = max(10_000, int(n))
    step = 10 ** max(0, int(math.log10(n)) - 1)
    return int(round(n / step) * step)


def _sort_tip(reader, md, sample, n_rg) -> Tip | None:
    schema = md.schema
    leaf_of = {schema.column(i).path: i for i in range(md.num_columns)}
    scored = []
    sorted_by = None
    if n_rg >= 2:
        for name in reader.file_schema.names:
            t = reader.column_type(name)
            if name not in leaf_of or not _orderable(t):
                continue
            ranges = _ranges(md, leaf_of[name])
            res = _overlap(ranges) if ranges else None
            if res is None:
                continue
            width, is_sorted = res
            if is_sorted and width < 0.5:
                sorted_by = sorted_by or name
            scored.append((name, width, t))
    if not scored and n_rg < 2:
        temporal = [n for n in (sample.column_names if sample is not None else [])
                    if _is_temporal(sample.column(n).type)]
        for name in temporal:
            col = sample.column(name).drop_null()
            if len(col) > 1 and pc.all(pc.greater_equal(col.slice(1), col.slice(0, len(col) - 1))).as_py():
                return Tip("sort", OK, f"Already ordered by `{name}`",
                           f"The rows are in `{name}` order, so once there are several row groups, filters on it "
                           "can skip most of them.")
        if temporal:
            name = temporal[0]
            return Tip("sort", SUGGEST, f"Sort by `{name}` when writing",
                       f"There is only one row group now, so nothing can be skipped. Once the data is in several "
                       f"row groups (see row group size), sorting by `{name}` lets date filters skip most of them.",
                       {"sort": [name]})
        return None

    def distinct_ratio(name):
        if sample is None or name not in sample.column_names:
            return 1.0
        col = sample.column(name).drop_null()
        return len(pc.unique(col)) / len(col) if len(col) else 1.0

    # filter-like columns first: dates/times, then few distinct values; skip near-unique and floats
    cands = []
    for name, width, t in scored:
        if width < 0.5 or pa.types.is_floating(t):
            continue
        ratio = distinct_ratio(name)
        rank = 0 if _is_temporal(t) else (1 if ratio <= 0.01 else 2 if ratio < 0.5 else 3)
        if rank == 3:
            continue
        cands.append((rank, -width, name, width))
    cands.sort()
    if sorted_by and (not cands or cands[0][0] != 0 or _is_temporal(reader.column_type(sorted_by))):
        return Tip("sort", OK, f"Already ordered by `{sorted_by}`",
                   f"Row groups hold separate ranges of `{sorted_by}`, so filters on it skip most of the data.")
    if not cands:
        return None
    _, _, name, width = cands[0]
    others = [c[2] for c in cands[1:3]]
    now = f" (The data is now ordered by `{sorted_by}`.)" if sorted_by else ""
    more = f" Other candidates: {', '.join(f'`{o}`' for o in others)}." if others else ""
    return Tip("sort", SUGGEST, f"Sort by `{name}` so filters can skip row groups",
               f"Each row group now spans on average {width:.0%} of all `{name}` values, so a filter like "
               f"`{name} = …` or a range on it has to read almost every group. Sorted, each group covers a narrow "
               f"slice and the rest is skipped using the footer statistics.{now}{more}", {"sort": [name]})


def _file_and_partition_tips(reader, ctx, sample, partition_min_bytes, distinct_counter) -> list[Tip]:
    tips = []
    src = reader.source
    total = ctx.total
    part_keys = list(src.partitions) or (list(src.table.partition_fields) if src.table is not None else [])
    prep = analyze_partitions(reader) if src.is_dataset else None
    files = prep.files if prep else []
    small = [f for f in files if f.flag in ("small", "empty")]
    if len(files) > 1 and len(small) > len(files) / 2 and total > SMALL_FILE_DATA_BYTES:
        target = max(1, math.ceil(total / TARGET_FILE_BYTES))
        tips.append(Tip("files", IMPORTANT, f"{len(small):,} of {len(files):,} files are small",
                        f"Average file {human_bytes(total / len(files))}. Every file costs a request and a footer "
                        f"read; {target:,} file(s) of about 256 MB would hold the same data.",
                        {"files": target}))
    if part_keys and prep is not None:
        n = len(prep.partitions)
        avg = total / max(1, n)
        if n > 20 and avg < 64 * MB:
            coarser = part_keys[:-1]
            what = (f"partition by {', '.join(f'`{k}`' for k in coarser)} only" if coarser
                    else "drop the partitioning")
            tips.append(Tip("partition", IMPORTANT if avg < 8 * MB else SUGGEST,
                            f"Partitions are too fine ({n:,} of {human_bytes(avg)} on average)",
                            f"Each partition should hold at least a few hundred MB. Coarser partitions, e.g. "
                            f"{what} (or months instead of days), mean fewer, bigger files.",
                            {"partition": coarser}))
        else:
            tips.append(Tip("partition", OK, f"Partitioning by {', '.join(part_keys)} looks right",
                            f"{n:,} partition(s) of {human_bytes(avg)} on average."))
        return tips
    if total < partition_min_bytes:
        tips.append(Tip("partition", OK, "No partitioning needed",
                        f"At {human_bytes(total)} the data reads fast as it is; partitioning it would only create "
                        "small files. Consider it above a few GB."))
        return tips
    tip = _partition_candidates(reader, ctx, sample, distinct_counter)
    if tip:
        tips.append(tip)
    return tips


def _partition_candidates(reader, ctx, sample, distinct_counter) -> Tip | None:
    if sample is None or not sample.num_rows:
        return None
    total = ctx.total
    shortlist = {}
    for name in sample.column_names:
        t = sample.column(name).type
        if pa.types.is_floating(t) or pa.types.is_nested(t) or pa.types.is_binary(t):
            continue
        col = sample.column(name).drop_null()
        if not len(col):
            continue
        if _is_temporal(t):
            shortlist[name] = ("date", f"CAST({_qi(name)} AS DATE)")
        else:
            d = len(pc.unique(col))
            if d <= 2000:
                shortlist[name] = ("value", _qi(name))
    if not shortlist:
        return None
    if distinct_counter is not None:
        counts = distinct_counter({n: expr for n, (_, expr) in shortlist.items()})
    else:
        counts = {}
        for n, (kind, _) in shortlist.items():
            col = sample.column(n).drop_null()
            if kind == "date":
                col = pc.cast(col, pa.date32()) if not pa.types.is_date(col.type) else col
            counts[n] = len(pc.unique(col))
    good, bad = [], []
    for name, d in counts.items():
        if not d:
            continue
        avg = total / d
        kind = shortlist[name][0]
        label = f"date of `{name}`" if kind == "date" else f"`{name}`"
        if d >= 2 and avg >= MIN_PARTITION_BYTES:
            good.append((d, name, kind, label, avg))
        elif d > 1:
            bad.append((label, d, avg))
    if not good:
        if bad:
            label, d, avg = max(bad, key=lambda b: b[2])
            return Tip("partition", OK, "No column makes a good partition",
                       f"For example {label} has {d:,} values: partitions of {human_bytes(avg)}, too small. "
                       "Sorting (see above) gives most of the benefit without small files.")
        return None
    good.sort(key=lambda g: (-g[0]))  # the most partitions that still keeps them big
    d, name, kind, label, avg = good[0]
    warn = ""
    big_bad = [b for b in bad if b[1] > 1000]
    if big_bad:
        bl, bd, bavg = big_bad[0]
        warn = f" Avoid {bl}: {bd:,} values would make partitions of only {human_bytes(bavg)}."
    settings = {"partition": [name]} if kind == "value" else {"partition_date": name}
    return Tip("partition", SUGGEST, f"Partition by {label}",
               f"It has about {d:,} distinct values, so partitions of about {human_bytes(avg)}: big enough, and "
               f"filters on it skip whole folders.{warn}", settings)


def _qi(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


# ---------------------------------------------------------------- rendering
class _Context:
    def __init__(self, reader, total: int, rows: int):
        self.reader = reader
        self.total = total
        self.rows = rows
        src = reader.source
        self.src = src
        self.remote = not src.is_local
        self.table = src.table
        self.dataset = src.is_dataset
        root = src.table.root if src.table is not None else src.fs_path
        self.in_path = src.file_url(root.rstrip("/")) if self.remote else root.rstrip("/")
        self.hive = bool(src.partitions) and src.file_partitions is None
        base = self.in_path
        if base.endswith((".parquet", ".parq", ".pq")):
            base = base.rsplit(".", 1)[0]
        base = base.split("*")[0].rstrip("/")
        self.out_dir = base + "_optimized"
        self.out_file = base + "_optimized.parquet"
        opts = src.storage_options or {}
        self.endpoint = opts.get("endpoint_url")

    @property
    def glob(self) -> str:
        if not self.dataset:
            return self.in_path
        if "*" in self.in_path:
            return self.in_path
        return self.in_path + "/**/*.parquet"


def _py_list(items) -> str:
    return "[" + ", ".join(repr(i) for i in items) + "]"


def render(tool: str, ctx: _Context, s: dict, only: str | None = None) -> str:
    """Code for ``tool`` that rewrites the data with settings ``s``."""
    if ctx.table is not None:
        from .tables import DELTA

        return (_render_delta if ctx.table.format == DELTA else _render_iceberg)(tool, ctx, s)
    return {"PyArrow": _pyarrow, "DuckDB": _duckdb, "Spark": _spark}[tool](ctx, s)


def _pyarrow(ctx: _Context, s: dict) -> str:
    lines = ["import pyarrow.compute as pc", "import pyarrow.dataset as ds", "import pyarrow.parquet as pq", ""]
    if ctx.remote:
        lines.append("# remote data: add filesystem=... (e.g. s3fs.S3FileSystem(endpoint_url=..., key=..., secret=...))")
    part = ', partitioning="hive"' if ctx.hive else ""
    lines.append(f'table = ds.dataset("{ctx.glob if "*" in ctx.in_path else ctx.in_path}", format="parquet"{part}).to_table()')
    lines.append("# to_table() loads everything into memory; for data bigger than RAM use the DuckDB or Spark version")
    if s.get("partition_date"):
        c = s["partition_date"]
        lines.append(f'table = table.append_column("{c}_date", pc.cast(table["{c}"], "date32"))')
    if s.get("sort"):
        keys = ", ".join(f'("{c}", "ascending")' for c in s["sort"])
        lines.append(f"table = table.sort_by([{keys}])")
    wopts = []
    wopts.append(f'compression="{s.get("compression", "zstd")}"')
    if s.get("dictionary"):
        wopts.append(f"use_dictionary={_py_list(s['dictionary'])}")
    wopts.append("write_statistics=True")
    rg = s.get("row_group_rows")
    parts = s.get("partition") if "partition" in s else None
    if s.get("partition_date"):
        parts = [f"{s['partition_date']}_date"]
    if parts or s.get("files"):
        lines.append("")
        lines.append("ds.write_dataset(")
        lines.append(f'    table, "{ctx.out_dir}", format="parquet",')
        lines.append(f"    file_options=ds.ParquetFileFormat().make_write_options({', '.join(wopts)}),")
        if parts:
            lines.append(f'    partitioning={_py_list(parts)}, partitioning_flavor="hive",')
        if rg:
            lines.append(f"    min_rows_per_group={rg}, max_rows_per_group={rg},")
        if s.get("files"):
            per_file = max(rg or 0, math.ceil(ctx.rows / s["files"]))
            if not rg:
                lines.append(f"    max_rows_per_group={min(1 << 20, per_file)},")
            lines.append(f"    max_rows_per_file={per_file},")
        lines.append('    existing_data_behavior="overwrite_or_ignore",')
        lines.append(")")
    else:
        if rg:
            wopts.insert(1, f"row_group_size={rg}")
        lines.append("")
        lines.append(f'pq.write_table(table, "{ctx.out_file}", {", ".join(wopts)})')
    return "\n".join(lines)


def _duckdb_secret(ctx: _Context) -> list[str]:
    if not ctx.remote:
        return []
    proto = ctx.in_path.split("://", 1)[0]
    if proto in ("s3", "s3a"):
        if ctx.endpoint:
            host = ctx.endpoint.split("://", 1)[-1]
            ssl = "true" if ctx.endpoint.startswith("https") else "false"
            return ["-- MinIO / S3-compatible, once per session. Keys come from AWS_ACCESS_KEY_ID and",
                    "-- AWS_SECRET_ACCESS_KEY in the environment (never paste them into scripts)",
                    "CREATE SECRET (TYPE s3, PROVIDER credential_chain, CHAIN 'env',",
                    f"               ENDPOINT '{host}', URL_STYLE 'path', USE_SSL {ssl});", ""]
        return ["CREATE SECRET (TYPE s3, PROVIDER credential_chain);  -- AWS credentials from your profile", ""]
    if proto in ("gs", "gcs"):
        return ["CREATE SECRET (TYPE gcs, PROVIDER credential_chain);", ""]
    if proto in ("abfs", "abfss", "az"):
        return ["CREATE SECRET (TYPE azure, PROVIDER credential_chain, ACCOUNT_NAME '<account>');", ""]
    return []


def _duckdb(ctx: _Context, s: dict) -> str:
    lines = _duckdb_secret(ctx)
    hive = ", hive_partitioning = true" if ctx.hive else ""
    select = "*"
    if s.get("partition_date"):
        c = s["partition_date"]
        select = f"*, CAST({_qi(c)} AS DATE) AS {_qi(c + '_date')}"
    lines.append("COPY (")
    lines.append(f"    SELECT {select} FROM read_parquet('{ctx.glob}'{hive})")
    if s.get("sort"):
        lines.append(f"    ORDER BY {', '.join(_qi(c) for c in s['sort'])}")
    opts = ["FORMAT parquet", f"COMPRESSION {s.get('compression', 'zstd')}"]
    if s.get("row_group_rows"):
        opts.append(f"ROW_GROUP_SIZE {s['row_group_rows']}")
    parts = s.get("partition") or ([f"{s['partition_date']}_date"] if s.get("partition_date") else None)
    target = ctx.out_file
    if parts:
        opts.append(f"PARTITION_BY ({', '.join(_qi(p) for p in parts)})")
        target = ctx.out_dir
    if s.get("files") and not parts:
        opts.append("FILE_SIZE_BYTES '256MB'")
        target = ctx.out_dir
    lines.append(f") TO '{target}' ({', '.join(opts)});")
    if s.get("dictionary"):
        lines.append("-- DuckDB uses dictionary encoding by itself for columns with few distinct values")
    return "\n".join(lines)


def _spark_path(ctx: _Context, p: str) -> str:
    return "s3a://" + p.split("://", 1)[1] if p.startswith("s3://") else p


def _spark_conf(ctx: _Context) -> list[str]:
    if ctx.remote and ctx.endpoint and ctx.in_path.startswith(("s3://", "s3a://")):
        return ["# MinIO / S3-compatible (set when building the SparkSession):",
                f'#   spark.hadoop.fs.s3a.endpoint={ctx.endpoint}',
                "#   spark.hadoop.fs.s3a.path.style.access=true",
                "#   spark.hadoop.fs.s3a.access.key / spark.hadoop.fs.s3a.secret.key from your environment", ""]
    return []


def _spark(ctx: _Context, s: dict) -> str:
    lines = _spark_conf(ctx)
    lines.append(f'df = spark.read.parquet("{_spark_path(ctx, ctx.in_path)}")')
    if s.get("partition_date"):
        c = s["partition_date"]
        lines.append(f'df = df.withColumn("{c}_date", df["{c}"].cast("date"))')
    parts = s.get("partition") or ([f"{s['partition_date']}_date"] if s.get("partition_date") else None)
    chain = ["(df"]
    if parts:
        chain.append(f'    .repartition({", ".join(repr(p) for p in parts)})  # one task per partition value')
    elif s.get("files"):
        chain.append(f"    .repartition({s['files']})  # about 256 MB per output file")
    if s.get("sort"):
        chain.append(f'    .sortWithinPartitions({", ".join(repr(c) for c in s["sort"])})')
    chain.append('    .write.mode("overwrite")')
    chain.append(f'    .option("compression", "{s.get("compression", "zstd")}")')
    if s.get("row_group_rows"):
        chain.append('    .option("parquet.block.size", 134217728)  # row groups of about 128 MB')
    if s.get("dictionary"):
        chain.append('    .option("parquet.enable.dictionary", "true")')
    if parts:
        chain.append(f'    .partitionBy({", ".join(repr(p) for p in parts)})')
    target = ctx.out_dir
    chain.append(f'    .parquet("{_spark_path(ctx, target)}"))')
    return "\n".join(lines + chain)


def _render_delta(tool: str, ctx: _Context, s: dict) -> str:
    path = ctx.in_path
    if tool == "PyArrow":
        lines = ["from deltalake import DeltaTable, WriterProperties", "", f'dt = DeltaTable("{path}")']
        props = f'WriterProperties(compression="{s.get("compression", "zstd").upper()}"'
        if s.get("row_group_rows"):
            props += f", max_row_group_size={s['row_group_rows']}"
        props += ")"
        if s.get("sort"):
            lines.append(f"dt.optimize.z_order({_py_list(s['sort'])}, writer_properties={props})")
        else:
            lines.append(f"dt.optimize.compact(target_size={TARGET_FILE_BYTES}, writer_properties={props})")
        lines.append("dt.vacuum(retention_hours=168, dry_run=False)  # later: removes the replaced files")
        if s.get("partition") is not None or s.get("partition_date"):
            lines.append("# changing partition columns needs a rewrite: write_deltalake(new_path, dt.to_pyarrow_dataset(),"
                         f" partition_by={_py_list(s.get('partition') or [s.get('partition_date', '') + '_date'])})")
        return "\n".join(lines)
    if tool == "Spark":
        t = f"delta.`{_spark_path(ctx, path)}`"
        lines = _spark_conf(ctx)
        if s.get("compression"):
            lines.append('spark.conf.set("spark.sql.parquet.compression.codec", "zstd")')
        lines.append(f'spark.sql("ALTER TABLE {t} SET TBLPROPERTIES (\'delta.targetFileSize\' = \'256mb\')")')
        z = f" ZORDER BY ({', '.join(s['sort'])})" if s.get("sort") else ""
        lines.append(f'spark.sql("OPTIMIZE {t}{z}")')
        if s.get("partition") is not None or s.get("partition_date"):
            lines.append("# new partition columns: rewrite with .write.format(\"delta\").partitionBy(...) to a new table")
        return "\n".join(lines)
    return ("-- DuckDB reads Delta tables (delta extension) but doesn't rewrite them in place.\n"
            "-- To make an optimized plain-Parquet copy:\n" +
            _duckdb(ctx, s).replace(f"read_parquet('{ctx.glob}'" + (", hive_partitioning = true" if ctx.hive else ""),
                                    f"delta_scan('{path}'"))


def _render_iceberg(tool: str, ctx: _Context, s: dict) -> str:
    path = ctx.in_path
    props = {"write.format.default": "parquet"}
    if s.get("compression"):
        props["write.parquet.compression-codec"] = "zstd"
    if s.get("row_group_rows"):
        props["write.parquet.row-group-size-bytes"] = str(TARGET_RG_BYTES)
    props["write.target-file-size-bytes"] = str(TARGET_FILE_BYTES)
    if tool == "PyArrow":
        lines = ["from pyiceberg.catalog import load_catalog", "",
                 'tbl = load_catalog("<catalog>").load_table("<db>.<table>")',
                 "with tbl.transaction() as tx:",
                 f"    tx.set_properties({props!r})"]
        if s.get("sort"):
            lines += ["with tbl.update_sort_order() as so:"] + [f'    so.asc("{c}")' for c in s["sort"]]
        if s.get("partition_date"):
            lines += ["from pyiceberg.transforms import DayTransform", "with tbl.update_spec() as spec:",
                      f'    spec.add_field("{s["partition_date"]}", DayTransform(), "{s["partition_date"]}_day")']
        elif s.get("partition"):
            lines += ["with tbl.update_spec() as spec:"] + [f'    spec.add_identity("{c}")' for c in s["partition"]]
        lines.append("# new settings apply to new writes; rewrite old files with Spark's rewrite_data_files")
        return "\n".join(lines)
    if tool == "Spark":
        t = "<catalog>.<db>.<table>"
        plist = ", ".join(f"'{k}' = '{v}'" for k, v in props.items())
        lines = _spark_conf(ctx) + [f'spark.sql("ALTER TABLE {t} SET TBLPROPERTIES ({plist})")']
        if s.get("partition_date"):
            lines.append(f'spark.sql("ALTER TABLE {t} ADD PARTITION FIELD days({s["partition_date"]})")')
        for c in s.get("partition") or []:
            lines.append(f'spark.sql("ALTER TABLE {t} ADD PARTITION FIELD {c}")')
        if s.get("sort"):
            order = ", ".join(s["sort"])
            lines.append(f'spark.sql("ALTER TABLE {t} WRITE ORDERED BY {order}")')
            lines.append(f"spark.sql(\"CALL <catalog>.system.rewrite_data_files(table => '<db>.<table>', "
                         f"strategy => 'sort', sort_order => '{order}')\")")
        else:
            lines.append("spark.sql(\"CALL <catalog>.system.rewrite_data_files(table => '<db>.<table>')\")")
        return "\n".join(lines)
    return ("-- DuckDB reads Iceberg tables (iceberg extension) but doesn't rewrite them in place.\n"
            "-- To make an optimized plain-Parquet copy:\n" +
            _duckdb(ctx, s).replace(f"read_parquet('{ctx.glob}'" + (", hive_partitioning = true" if ctx.hive else ""),
                                    f"iceberg_scan('{path}'"))


def format_text(advice: Advice, tool: str | None = None) -> str:
    """Plain-text advice for the command line. ``tool``: one of TOOLS, or None for all."""
    tools = [tool] if tool else list(TOOLS)
    lines = [f"Write advice: {advice.source}"]
    lines += [f"  {k}: {v}" for k, v in advice.facts.items()]
    lines += ["", advice.summary(), ""]
    for t in advice.tips:
        mark = {IMPORTANT: "!!", SUGGEST: " >", OK: "ok"}[t.level]
        lines.append(f"[{mark}] {t.title}")
        lines.append(f"     {t.why}")
        for name in tools if t.level != OK and not advice.recipe else []:
            lines.append(f"     --- {name}")
            lines += ["     " + ln for ln in t.code.get(name, "").splitlines()]
        lines.append("")
    if advice.recipe:
        lines.append("Rewrite recipe (all changes at once):")
        for name in tools:
            lines.append(f"--- {name}")
            lines.append(advice.recipe[name])
            lines.append("")
    return "\n".join(lines).rstrip()


class DistinctCounter:
    """Approximate distinct counts over the whole source with one DuckDB pass (cancellable)."""

    def __init__(self, source, memory_limit: str = "512MB"):
        import duckdb

        config = {"memory_limit": memory_limit}
        if "memory" in source.protocols:
            config["threads"] = 1
        self.source = source
        self.con = duckdb.connect(config=config)
        if not source.is_local:
            self.con.register_filesystem(source.fs)

    def __call__(self, exprs: dict[str, str]) -> dict[str, int]:
        if not exprs:
            return {}
        names = list(exprs)
        sel = ", ".join(f"approx_count_distinct({exprs[n]})" for n in names)
        row = self.con.execute(f"SELECT {sel} FROM {self.source.scan_sql()}").fetchone()
        return {n: int(v or 0) for n, v in zip(names, row)}

    def interrupt(self) -> None:
        try:
            self.con.interrupt()
        except Exception:  # noqa: BLE001
            pass

    def close(self) -> None:
        try:
            self.con.close()
        except Exception:  # noqa: BLE001
            pass


def run_advice(reader, memory_limit: str = "512MB", **kw) -> Advice:
    """:func:`advise` with a DuckDB distinct counter (what the app and the command line use)."""
    counter = DistinctCounter(reader.source, memory_limit)
    try:
        return advise(reader, distinct_counter=counter, **kw)
    finally:
        counter.close()
