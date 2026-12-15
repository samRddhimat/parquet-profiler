# Parquet Profiler

A lightweight desktop app (Python + Qt) for browsing and profiling **huge** Parquet files,
whether they sit on your disk, in cloud storage or inside a container.

Rows are loaded only when they scroll into view, in small blocks held in a bounded LRU cache,
so memory stays flat. A 200-million-row file opens in well under a second and the app stays
around 150–250 MB of RAM.

![layout](docs/layout.png)

## Features (v0.4)

| Area | What you get |
| --- | --- |
| **Open** | Local files, `s3://`, `gs://`, `abfs://`/`az://`, `http(s)://` and any other [fsspec](https://filesystem-spec.readthedocs.io/) URL. Optional storage options as JSON. Recent files list. |
| **Lazy table** | `QAbstractTableModel` backed by `pyarrow` row groups. Blocks of N rows (default 5,000) are read with a generator (`iter_batches`) on a background thread and kept in an LRU cache (default 32 blocks). The next block is prefetched. |
| **Table structure panel** (toggle `Ctrl+1`) | Schema tree with nested structs, lists and maps; file info (rows, row groups, sizes, writer); per-row-group sizes; raw Parquet schema. |
| **Column picker** (toggle `Ctrl+2`) | Show or hide columns with a filter box. Hidden columns are never read from the file. |
| **Statistics** (toggle `Ctrl+3`) | Footer stats for every leaf column straight from metadata (nulls, min/max, sizes, compression ratio, encodings), with no data read, plus quick flags (*All null*, *Constant*, *Mostly null*). **Deep column profile** in the background: a histogram (values, dates or text/list lengths), the most common values with the share of all other values, mean/std dev/percentiles, outliers, and data-quality warnings. Can be limited to the rows matching the filter. Cancellable. |
| **Row groups** (toggle `Ctrl+4`) | Every row group's first row, row count, size and compression ratio, with the chosen column's nulls, min, max, size and encodings from the footer. **Scan groups** adds exact per-group counts, min/max and distinct values, or how many rows of each group match the filter. Double-click a group to jump to it. |
| **Key skew** (toggle `Ctrl+5`, run `Ctrl+K`) | Tick one or more key columns (a composite key) and find keys that repeat heavily and would skew a group-by, join or partitioning: the heaviest keys with their share of rows, the skew ratio (heaviest key ÷ average key), how much the top 1% of keys hold, null keys, and how many keys are small, medium or huge. Warnings when a few keys dominate. Follows the filter. Cancellable. |
| **Profile report** (`Ctrl+Shift+P`) | Profiles every shown column and saves one self-contained HTML page: summary, data-quality overview, the latest key skew check, a section per column with histogram and top values, and the row-group table. Opens in any browser, follows light/dark mode, prints cleanly. |
| **Filter** (`Ctrl+F`) | Type a SQL `WHERE` condition in the bar above the table, e.g. `amount > 100 AND category = 'books'`, and press Enter. DuckDB runs it over the Parquet file in the background: only the needed columns are read and row groups whose min/max rule them out are skipped. The bar shows *N of M rows match*; the row header shows each row's original row number. Recent filters are offered as you type. |
| **Sort** | Click a column header to sort ascending, again for descending, a third time to remove it. **Shift+click** adds a second (third, …) sort key. Sorting works with or without a filter, also on columns you have hidden. Nulls go last; ties keep file order. |
| **Export** (`Ctrl+E`) | Save the current view (filter, sort and visible columns) as CSV or Parquet. DuckDB streams it straight to the file; nothing is loaded into the app. Cancellable. |
| **Type colors** | Every column is colored by data type: a dot in the table header, the structure tree and the column picker, plus a faint tint on the cells (turn off in **View > Color cells by data type**). A legend sits above the table. Colors are tuned separately for light and dark themes and follow the theme when it changes. |
| **Navigation** | Go to row (`Ctrl+G`), fit columns to the visible rows (`Ctrl+R`), profile the current column (`Ctrl+P`), check key skew (`Ctrl+K`), save a profile report (`Ctrl+Shift+P`). |
| **Status bar** | Row/column counts, cache use and process memory. |

## Install

Python 3.10 or newer.

```bash
python -m venv .venv
source .venv/bin/activate            # Windows: .venv\Scripts\activate
pip install -e ".[dev]"              # core + pytest + numpy
pip install -e ".[cloud]"            # optional: S3, GCS, Azure, HTTP back-ends
```

Or just `pip install -r requirements.txt`.

## Run

```bash
python scripts/make_sample.py --rows 1000000 --out data/sample.parquet   # sample data
parquet-profiler data/sample.parquet
# or: python -m parquet_profiler data/sample.parquet
```

Options:

```
parquet-profiler [PATH_OR_URL] [--storage-options JSON] [--block-size 5000]
                 [--cache-blocks 32] [--duckdb-memory 512MB] [--reset-layout]
```

Memory used by the table is roughly `block-size × cache-blocks × row width`. Lower either
value for very wide tables. `--duckdb-memory` caps the RAM DuckDB uses for filters, sorts, profiles and
exports; above it DuckDB spills to a temp folder on disk.

### Filter, sort and export

| Filter example | Meaning |
| --- | --- |
| `amount > 100 AND category = 'books'` | numbers and text (text in single quotes) |
| `customer LIKE 'cust_1%'` / `customer ILIKE '%abc%'` | pattern match (ILIKE ignores case) |
| `created_at >= '2024-06-01' AND created_at < '2024-07-01'` | date/time range |
| `is_member` / `NOT is_member` | booleans |
| `amount IS NULL` | missing values |
| `list_contains(tags, 'sale')` / `len(tags) > 2` | list columns |
| `address.city IN ('Chennai', 'Pune')` | fields inside a struct |
| `"Order Date" > '2024-01-01'` | column names with spaces or capitals go in double quotes |

You can type `WHERE` in front or leave it out. Anything DuckDB accepts in a `WHERE` clause works
(its functions, `CASE`, casts, regexes, …), but only one expression: semicolons and extra
statements are refused. Press **Esc** in the box or **Clear** to go back to the whole file.

How it works: when you apply a filter or sort, DuckDB writes the matching rows (only the shown
columns plus each row's original row number) into a table in a private temp folder on your local
disk, sorting out of core if needed. The table then pages through that result in blocks, exactly
as it does with the file itself, so memory stays flat. The status bar shows how much disk the view
uses; the folder is deleted when you close the file or apply a new view. For a 20-million-row,
450 MB test file: a selective filter took about 2 s, a full sort on a text column about 20 s,
and the app peaked around 800 MB of RAM with the default `--duckdb-memory 512MB`.

A loose filter or a sort on a huge file needs free local disk about the size of the shown
columns (compressed). Hide columns you don't need first to make it faster and smaller.

Remote files (`s3://`, `gs://`, `https://`, …) work the same way: DuckDB reads them through the
same fsspec connection, using the Parquet statistics to fetch only what it needs.

### Profiling

![profiling](docs/profiling.png)

Pick a column in the **Statistics** panel (or select a cell and press `Ctrl+P`) and press
**Profile column**. You get:

| Part | What it shows |
| --- | --- |
| **Metrics** | Rows, non-null, nulls, null %, distinct (approx.), min, max. Numbers add mean, std dev, 25th/50th/75th percentiles (approx.), zeros, negatives, NaN, infinite and outlier counts (1.5× and 3× the interquartile range). Text adds min/avg/max length, empty strings and values with leading/trailing spaces. Lists add min/avg/max length and empty lists. |
| **Histogram** | Numbers: equal-width bins with round edges (0–50, 50–100, …); whole numbers with a small range get one bin per value. Dates and timestamps: equal time spans. Text and lists: the distribution of their lengths. Hover a bar for its range, count and share. Set the number of bins next to *Top*. |
| **Most common values** | The top N values and their counts, plus one row for all other values. Nulls count as a value here. |
| **Quality flags** | ⚠ Warnings: *all null*, *constant*, *mostly null* (50% or more), *NaN* or *infinite* numbers, *empty strings*, and *type outliers*: a text column where at least 90% of the values are numbers (or dates) but some are not, with examples such as `'n/a'`. Notes: numbers or dates stored as text, values with spaces around them, extreme values, and columns that look unique (possible keys). |

**Only filtered rows**: when the filter bar has a filter, tick this to profile only the matching
rows (it's ticked by default). The row-group scan has the same box.

**Save report…** (or **Data > Save profile report**, `Ctrl+Shift+P`) profiles every column that is
shown in the table (hide columns in the column picker to leave them out), with the same filter
choice, top N and bins, and writes an HTML file. A progress bar shows which column it is on;
**Cancel** stops it and nothing is written.

How it stays fast and light:

* Every step is one streaming DuckDB query that reads only that column (and the columns the
  filter uses) and skips row groups the filter rules out. A profile is three passes at most:
  metrics, histogram, top values. Distinct counts (HyperLogLog) and percentiles (t-digest) are
  approximate so they need almost no memory.
* DuckDB's memory is capped by `--duckdb-memory`; a top-values count over millions of distinct
  values spills to a private temp folder instead of growing.
* The footer is checked first: a column the footer says is all null, or constant with no nulls,
  is answered without reading any data.
* For a 5-million-row, 113 MB test file each column took 0.02–0.6 s, a report of all 11 columns
  took 1.7 s, and the process peaked under 300 MB of RAM.

### Key skew

![key skew](docs/key_skew.png)

When data is grouped, joined or partitioned by a key (Spark, Dask, a database shuffle, …), all
rows with the same key go to the same task. If a few keys hold most of the rows, those tasks
run far longer than the rest, or run out of memory. The **Key skew** panel (`Ctrl+5`, a tab
next to Statistics) finds them.

1. Tick the key column on the left. Tick several for a composite key, e.g.
   `customer + region` (the search box helps with wide tables).
2. Press **Check skew**. Or select a cell in the table and press `Ctrl+K`: with nothing ticked
   yet, that column becomes the key.

| Result | What it tells you |
| --- | --- |
| **Heaviest keys** | The top N keys (one column per key column) with their rows, share of all rows and running total. |
| **Skew ratio** | The heaviest key's rows divided by the average rows per key. 1 means perfectly even; 100 means one key is as big as a hundred average keys. |
| **Top 1% of keys hold** | The share of rows held by the biggest 1% of keys, and the *99th percentile rows per key* (the smallest of those keys). |
| **Rows with a null key** | Rows where any key column is null. They all fall into one group, which is a common hidden cause of skew in joins. |
| **Rows per key** | How many keys appear once, 2–9 times, 10–99 times, and so on, and how many rows each band holds. |

Warnings (⚠): a **heavy key** (one non-null key with 5% or more of the rows and at least 10× the
average), **skewed** (with 100 or more keys, the top 1% hold half the rows or more) and **null
keys** (5% or more of the rows). Notes: only a few distinct keys (fewer than 16 limits how many
tasks can run in parallel), and "uneven" when the ratio is high but the heaviest key is still a
small share. The thresholds are constants at the top of `core/skew.py`.

With a filter in the filter bar and *Only filtered rows* ticked, only matching rows count. The
latest check is added to the HTML report.

It runs two streaming DuckDB queries that read only the key columns: one counts rows per key and
summarises those counts, one lists the heaviest keys. On the 5-million-row test file, a key with
5 million distinct values took about 1 s and the process peaked around 420 MB with the default
`--duckdb-memory 512MB` (DuckDB spills to disk above it); keys with tens of thousands of values
took under a second.

If you find a heavy key, the usual fixes are to handle it separately, add a "salt" column to
spread it over several tasks, or broadcast the small side of a join. For null keys, filter them
out before the join or give them a substitute value.

### Row groups

The **Row groups** panel (`Ctrl+4`, a tab next to Statistics) lists every row group with its first
row, row count, compressed size (with a shaded bar so big or small groups stand out) and
compression ratio. Choose a column to see its per-group nulls, min, max, size and encodings,
straight from the footer.

**Scan groups** reads that column once and adds exact per-group rows, nulls, min, max and distinct
count. With a filter active and *Only filtered rows* ticked, the first added column becomes
**Matching rows**: how many rows of each group match. Groups showing 0 hold nothing you are
looking for, and the min/max columns show why. Double-click a group to jump to its first row in
the table (clear the filter first).

### Cloud storage

Credentials come from the usual places (AWS profile or env vars, `gcloud auth`, `az login`).
Extra fsspec options can be passed in **File > Open URL** or on the command line:

```bash
parquet-profiler s3://my-bucket/events/2024.parquet --storage-options '{"profile": "analytics"}'
parquet-profiler s3://public-bucket/file.parquet --storage-options '{"anon": true}'
parquet-profiler gs://my-bucket/file.parquet
parquet-profiler "abfs://container@account.dfs.core.windows.net/file.parquet"
parquet-profiler https://example.com/data/file.parquet
```

Only the footer and the blocks you look at are downloaded (HTTP range requests).

### Files inside a container

The app reads any path it can see, so make the container's file visible to it:

* **Bind mount / volume** (best for large files): start the container with
  `-v /host/dir:/data` and open `/host/dir/file.parquet`. For an existing named volume,
  `docker volume inspect <name>` shows its host path (Linux).
* **Copy it out**: `docker cp <container>:/path/file.parquet ./data/`.
* **Kubernetes**: `kubectl cp <pod>:/path/file.parquet ./data/file.parquet`.
* **Expose it over HTTP or object storage** from the container (e.g. MinIO or `python -m http.server`)
  and open the `http://` / `s3://` URL. Remote files are streamed, not copied.
* Or run the app itself inside the container with X11/Wayland forwarding.

## How it works

```
                  ┌─────────────────────────── GUI thread ───────────────────────────┐
 QTableView ──▶ ParquetTableModel.data(row) ──▶ block cached? ──yes──▶ cell value
                                                     │ no
                                                     ▼
                                   placeholder "…", queue load ─┐
                  └──────────────────────────────────────────────│──────────────────┘
                                                                 ▼  (1 worker thread)
 ParquetReader.get_block((row_group, block)) ──▶ iter_batches generator ──▶ LRU cache
                                                                 │
                                             dataChanged ◀───────┘  (repaint those rows)
```

* `core/source.py` resolves a path or URL to an fsspec filesystem.
* `core/reader.py` (`ParquetReader`) reads only the footer on open, maps a row number to
  `(row_group, block)`, decodes blocks with a generator that is reused while you scroll forward,
  and caches them. `iter_blocks()` streams the whole file for future export features.
* `core/stats.py` collects footer stats.
* `core/profile.py` (`ColumnProfiler`) runs the deep column profiles (metrics, histogram, top
  values, quality flags) and the per-row-group scan with DuckDB, which reads remote files
  through the same fsspec filesystem.
* `core/rowgroups.py` reads per-row-group sizes and column chunk stats from the footer.
* `core/skew.py` runs the key skew check.
* `core/report.py` writes the HTML profile report.
* `core/types.py` holds the type categories and their light/dark colors, shared by the app
  and the report.
* `core/query.py` (`QueryEngine`, `QueryResult`) builds filtered/sorted views in an on-disk
  DuckDB database and pages through them with the same block interface as `ParquetReader`, and
  streams exports with `COPY ... TO`.
* `ui/` contains the Qt main window, filter bar, table model, dock panels (`stats_panel.py`,
  `row_group_panel.py`, `skew_panel.py`, …), the histogram widget and `type_colors.py` (color dots, tints, legend).

Qt views measure their height in 32-bit pixels, so files with more than 50 million rows are
shown through a movable 50-million-row window. **Go to row** moves the window, and the status bar
shows which rows are in view.

## Tests

```bash
QT_QPA_PLATFORM=offscreen pytest -q
```

The tests cover block boundaries, cache bounds, column selection, a remote filesystem (fsspec's
in-memory one standing in for S3), filters, sorts, exports, rejected filters, type colors in
light and dark themes, deep profiles (histogram bins, outliers, every quality flag, footer
shortcuts, filtered profiles, cancel), per-row-group scans, key skew (heavy keys, null keys, composite keys, filters, cancel), the HTML report (escaping, no
scripts) and the GUI (headless). They pass with DuckDB 1.1, 1.4
and 2.0.

## Known limits

* Jumping into the middle of a very large row group decodes the blocks before it in that row
  group once (later blocks are then cached or streamed). Files written with row groups of about
  100k–1M rows behave best.
* Nested columns are shown as JSON text in the table. Profiles of struct/map columns show only
  null counts (list columns also get a length histogram). In the Row groups panel you can scan
  a struct's fields one by one (e.g. `address.city`).
* Exact distinct counts are not computed; DuckDB's HyperLogLog estimate is used instead.
  Percentiles are approximate too, and "looks unique" allows for that 2% error.
* A filter or sort scans the file once (in the background) before results show; there is no
  live "first rows while scanning" preview yet.
* CSV export writes nested columns (lists, structs) as DuckDB's text form, e.g.
  `{'city': Pune, 'zip': 53301}`. Use Parquet export to keep them nested.
* Quality flags use fixed thresholds (50% nulls is "mostly null", 90% numeric text is "type
  outliers"). They are constants at the top of `core/profile.py` if you want to change them.
* The footer-stats panel and the footer columns of the Row groups panel always describe the
  whole file; only the profile and the scan columns follow the filter.

## Roadmap

1. ~~Filter bar using SQL `WHERE` via DuckDB, with row-group pruning~~ (v0.2)
2. ~~Background sort~~ (v0.2); search within a column
3. ~~Histograms and value distributions~~ (v0.3)
4. ~~Row-group view with per-group stats; data quality report~~ (v0.3)
5. Open a partitioned folder or dataset as one table; compare two schemas
6. ~~Export the current view to CSV or Parquet~~ (v0.2); Excel; ~~save the profile as HTML~~ (v0.3)
7. Saved connection profiles; ~~profile the filtered view~~ (v0.3)
8. ~~Find skewed keys~~ (v0.4); compare two profiles (two files, or the same file before and after a filter)

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE). Copyright 2026 Gooseberry.

The libraries the app uses keep their own licenses (Apache 2.0, MIT, BSD and, for PySide6,
LGPL 3.0); they are listed in [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md), which also
explains what the LGPL asks of you if you ever ship a bundled executable.
