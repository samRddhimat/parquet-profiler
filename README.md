# Parquet Profiler

A lightweight desktop app (Python + Qt) for browsing and profiling **huge** Parquet files,
whether they sit on your disk, in cloud storage or inside a container.

Rows are loaded only when they scroll into view, in small blocks held in a bounded LRU cache,
so memory stays flat. A 200-million-row file opens in well under a second and the app stays
around 150–250 MB of RAM.

![layout](docs/layout.png)

## Features (v0.2)

| Area | What you get |
| --- | --- |
| **Open** | Local files, `s3://`, `gs://`, `abfs://`/`az://`, `http(s)://` and any other [fsspec](https://filesystem-spec.readthedocs.io/) URL. Optional storage options as JSON. Recent files list. |
| **Lazy table** | `QAbstractTableModel` backed by `pyarrow` row groups. Blocks of N rows (default 5,000) are read with a generator (`iter_batches`) on a background thread and kept in an LRU cache (default 32 blocks). The next block is prefetched. |
| **Table structure panel** (toggle `Ctrl+1`) | Schema tree with nested structs, lists and maps; file info (rows, row groups, sizes, writer); per-row-group sizes; raw Parquet schema. |
| **Column picker** (toggle `Ctrl+2`) | Show or hide columns with a filter box. Hidden columns are never read from the file. |
| **Statistics** (toggle `Ctrl+3`) | Footer stats for every leaf column straight from metadata (nulls, min/max, sizes, compression ratio, encodings), with no data read. On-demand column profile via DuckDB in the background: rows, nulls, approximate distinct count, min/max, mean/std dev/median, string lengths, list lengths, top-N values, and *all null* / *constant* flags. Cancellable. |
| **Filter** (`Ctrl+F`) | Type a SQL `WHERE` condition in the bar above the table, e.g. `amount > 100 AND category = 'books'`, and press Enter. DuckDB runs it over the Parquet file in the background: only the needed columns are read and row groups whose min/max rule them out are skipped. The bar shows *N of M rows match*; the row header shows each row's original row number. Recent filters are offered as you type. |
| **Sort** | Click a column header to sort ascending, again for descending, a third time to remove it. **Shift+click** adds a second (third, …) sort key. Sorting works with or without a filter, also on columns you have hidden. Nulls go last; ties keep file order. |
| **Export** (`Ctrl+E`) | Save the current view (filter, sort and visible columns) as CSV or Parquet. DuckDB streams it straight to the file; nothing is loaded into the app. Cancellable. |
| **Type colors** | Every column is colored by data type: a dot in the table header, the structure tree and the column picker, plus a faint tint on the cells (turn off in **View > Color cells by data type**). A legend sits above the table. Colors are tuned separately for light and dark themes and follow the theme when it changes. |
| **Navigation** | Go to row (`Ctrl+G`), fit columns to the visible rows (`Ctrl+R`), profile the current column (`Ctrl+P`). |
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
value for very wide tables. `--duckdb-memory` caps the RAM DuckDB uses for filters, sorts and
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
* `core/stats.py` collects footer stats and runs DuckDB column profiles (DuckDB reads remote
  files through the same fsspec filesystem).
* `core/query.py` (`QueryEngine`, `QueryResult`) builds filtered/sorted views in an on-disk
  DuckDB database and pages through them with the same block interface as `ParquetReader`, and
  streams exports with `COPY ... TO`.
* `ui/` contains the Qt main window, filter bar, table model, dock panels and `type_colors.py`
  (type categories, light/dark colors, legend).

Qt views measure their height in 32-bit pixels, so files with more than 50 million rows are
shown through a movable 50-million-row window. **Go to row** moves the window, and the status bar
shows which rows are in view.

## Tests

```bash
QT_QPA_PLATFORM=offscreen pytest -q
```

The tests cover block boundaries, cache bounds, column selection, a remote filesystem (fsspec's
in-memory one standing in for S3), DuckDB profiles, filters, sorts, exports, rejected filters,
type colors in light and dark themes, and the GUI (headless). They pass with DuckDB 1.1, 1.4
and 2.0.

## Known limits

* Jumping into the middle of a very large row group decodes the blocks before it in that row
  group once (later blocks are then cached or streamed). Files written with row groups of about
  100k–1M rows behave best.
* Nested columns are shown as JSON text in the table. Profiles of struct/map columns show only
  null counts; profile their leaf fields by selecting them in DuckDB.
* Exact distinct counts are not computed; DuckDB's HyperLogLog estimate is used instead.
* A filter or sort scans the file once (in the background) before results show; there is no
  live "first rows while scanning" preview yet.
* CSV export writes nested columns (lists, structs) as DuckDB's text form, e.g.
  `{'city': Pune, 'zip': 53301}`. Use Parquet export to keep them nested.
* Profiles (Statistics panel) always cover the whole file, not the filtered view.

## Roadmap

1. ~~Filter bar using SQL `WHERE` via DuckDB, with row-group pruning~~ (v0.2)
2. ~~Background sort~~ (v0.2); search within a column
3. Histograms and value distributions
4. Row-group view with per-group stats; data quality report
5. Open a partitioned folder or dataset as one table; compare two schemas
6. ~~Export the current view to CSV or Parquet~~ (v0.2); Excel; save the profile as HTML
7. Saved connection profiles; profile the filtered view

## License

MIT
