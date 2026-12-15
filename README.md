# Parquet Profiler

A lightweight desktop app (Python + Qt) for browsing and profiling **huge** Parquet files,
whether they sit on your disk, in cloud storage or inside a container.

Rows are loaded only when they scroll into view, in small blocks held in a bounded LRU cache,
so memory stays flat. A 200-million-row file opens in well under a second and the app stays
around 150–250 MB of RAM.

![layout](docs/layout.png)

## Features (v0.1)

| Area | What you get |
| --- | --- |
| **Open** | Local files, `s3://`, `gs://`, `abfs://`/`az://`, `http(s)://` and any other [fsspec](https://filesystem-spec.readthedocs.io/) URL. Optional storage options as JSON. Recent files list. |
| **Lazy table** | `QAbstractTableModel` backed by `pyarrow` row groups. Blocks of N rows (default 5,000) are read with a generator (`iter_batches`) on a background thread and kept in an LRU cache (default 32 blocks). The next block is prefetched. |
| **Table structure panel** (toggle `Ctrl+1`) | Schema tree with nested structs, lists and maps; file info (rows, row groups, sizes, writer); per-row-group sizes; raw Parquet schema. |
| **Column picker** (toggle `Ctrl+2`) | Show or hide columns with a filter box. Hidden columns are never read from the file. |
| **Statistics** (toggle `Ctrl+3`) | Footer stats for every leaf column straight from metadata (nulls, min/max, sizes, compression ratio, encodings), with no data read. On-demand column profile via DuckDB in the background: rows, nulls, approximate distinct count, min/max, mean/std dev/median, string lengths, list lengths, top-N values, and *all null* / *constant* flags. Cancellable. |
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
                 [--cache-blocks 32] [--reset-layout]
```

Memory used by the table is roughly `block-size × cache-blocks × row width`. Lower either
value for very wide tables.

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
* `ui/` contains the Qt main window, table model and dock panels.

Qt views measure their height in 32-bit pixels, so files with more than 50 million rows are
shown through a movable 50-million-row window. **Go to row** moves the window, and the status bar
shows which rows are in view.

## Tests

```bash
QT_QPA_PLATFORM=offscreen pytest -q
```

The tests cover block boundaries, cache bounds, column selection, a remote filesystem (fsspec's
in-memory one standing in for S3), DuckDB profiles and the GUI (headless).

## Known limits

* Jumping into the middle of a very large row group decodes the blocks before it in that row
  group once (later blocks are then cached or streamed). Files written with row groups of about
  100k–1M rows behave best.
* Nested columns are shown as JSON text in the table. Profiles of struct/map columns show only
  null counts; profile their leaf fields by selecting them in DuckDB.
* Exact distinct counts are not computed; DuckDB's HyperLogLog estimate is used instead.

## Roadmap

1. Filter bar using SQL `WHERE` via DuckDB, with row-group pruning
2. Background sort; search within a column
3. Histograms and value distributions
4. Row-group view with per-group stats; data quality report
5. Open a partitioned folder or dataset as one table; compare two schemas
6. Export the current view to CSV, Parquet or Excel; save the profile as HTML
7. Saved connection profiles; dark mode

## License

MIT
