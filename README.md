# Parquet Profiler

A lightweight desktop app (Python + Qt) for browsing and profiling **huge** Parquet files,
whether they sit on your disk, in cloud storage or inside a container.

Rows are loaded only when they scroll into view, in small blocks held in a bounded LRU cache,
so memory stays flat. A 200-million-row file opens in well under a second and the app stays
around 150–250 MB of RAM.

![layout](docs/layout.png)

## Features (v0.10)

| Area | What you get |
| --- | --- |
| **Open** | Local files, `s3://`, `gs://`, `abfs://`/`az://`, `http(s)://` and any other [fsspec](https://filesystem-spec.readthedocs.io/) URL. Optional storage options as JSON. Recent files list that remembers which connection each entry used. |
| **Folders as one table** (`Ctrl+Shift+O`) | Open a whole folder (a Spark/Hive-style partitioned table) or a glob like `s3://bucket/sales/year=2024/*.parquet` as one table. Folder names such as `year=2024/region=eu` become columns you can filter, sort and profile. `_SUCCESS`, `.crc` and `_temporary` files are skipped. Files whose schemas differ are combined by column name (a column missing from a file shows as null; `int32` + `int64` become `int64`). |
| **Saved connections** (File > Connections) | Named connections for **MinIO** (or any S3-compatible store), Amazon S3, Google Cloud Storage and Azure. Test a connection before saving it. Secrets go to your operating system's keychain or are read from environment variables, never into the settings file. |
| **Bucket browser** (File > Open URL > **Browse…**) | Click through the buckets (or Azure containers) and folders of a saved connection instead of typing `s3://` paths: names, sizes and modified times, Parquet files marked, **Delta Lake and Iceberg table folders recognised**, a filter box for big folders. Double-click a folder to go in; **Open** picks a file, a folder (opened as one table) or a table. On the command line: `--ls`. |
| **Delta Lake and Iceberg tables** | Open a table folder (local, S3/MinIO, GCS, Azure) like any folder: the app reads the table's log and shows exactly the files of the latest snapshot, never deleted or replaced ones. **File > Table history** (`Ctrl+Shift+H`) lists every version with its time, operation and row/file counts; pick one, or type a date, to see the table as it was then (time travel). Delta partition values come from the log. Rows deleted without rewriting files (**Delta deletion vectors**, **Iceberg position and equality delete files**) are hidden everywhere: table, filters, profiles, rules, diffs and exports. |
| **Partitions** (toggle `Ctrl+6`) | Rows, size and file count per partition (`year=2026/month=12` folders, Delta/Iceberg partitions, or plain sub-folders), the files of the selected partition, and flags for small files (the small-file problem), oversized files, empty files and partitions with far more rows than the rest. Footers and file listing only. Double-click a partition to filter the table to it. |
| **Quality rules** (toggle `Ctrl+7`, run `Ctrl+Shift+R`) | Write checks such as `unique id`, `not_null city`, `check amount > 0`, `null_pct email <= 5`, `rows >= 1` or `columns id, amount`, and see pass/fail for every file and for the whole table. Double-click a failure to show its rows. Rules can be saved to a file and run from the command line (`--rules`), which exits with 1 on failure. |
| **Compare data** (`Ctrl+Shift+K`) | Compare two files, folders or Delta/Iceberg versions row by row on one or more key columns: rows **added**, **removed** and **changed**, with which columns changed and their old and new values. Ignore columns (such as `updated_at`), allow a numeric tolerance, export every difference to Parquet or CSV. **Table history** has *Compare data with shown…* for two versions of a table. On the command line: `--diff A B --key id`. |
| **Personal data** (toggle `Ctrl+9`, scan `Ctrl+Shift+I`) | Finds columns that look like emails, Indian mobile numbers, **Aadhaar** (Verhoeff check digit), **PAN**, GSTIN, payment cards (Luhn), UPI IDs, IP addresses, **Singapore NRIC/FIN**, **Malaysia MyKad**, **Thailand ID** and
**Philippines PhilSys/SSS/TIN/UMID/PhilHealth** numbers, from a sample of rows spread over the data plus column names (`dob`, `full_name`, `address`, …). Examples are always masked. Double-click a finding to show the matching rows. On the command line: `--pii`. |
| **Write advice** (toggle `Ctrl+8`, run `Ctrl+Shift+W`) | Measures how the data is written and suggests better row group size, compression, sort order, partition columns, dictionary encoding and file sizes. Savings are measured on a 100,000-row sample, not guessed. Every tip comes with ready-to-use code for **PyArrow**, **DuckDB** and **Spark**, plus one rewrite recipe that applies all of them. Delta Lake and Iceberg tables get their own commands (`OPTIMIZE`/`ZORDER`, `rewrite_data_files`). On the command line: `--advise`. |
| **Schema drift report** (`Ctrl+Shift+D`) | For a folder or glob (local, S3/MinIO, GCS, Azure), reads every file's footer (never the data) and shows which file introduced each schema change, with files ordered by path or by modified time. Each change is labelled **safe** (new nullable column, widened type such as `int32` → `int64`, column now nullable) or **breaking** (dropped column, narrowed or incompatible type, column now NOT NULL, new required column, likely rename). When you open a folder whose files don't all match, the status bar says so and links to the report. |
| **Compare schemas** (`Ctrl+Shift+C`) | Put two files or folders side by side (local or remote): fields only in one, type changes (marked safe when one side only widens the other, like `int32` → `int64`), nullability changes and, optionally, column order. Nested struct fields are compared one by one. Also on the command line: `parquet-profiler --compare A B`. |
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
pip install -e ".[dev]"              # core + pytest, numpy, s3fs and moto for the tests
pip install -e ".[cloud]"            # optional: S3, GCS, Azure, HTTP back-ends
pip install -e ".[minio]"            # optional: just the S3 back-end, for MinIO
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
parquet-profiler [PATH_OR_URL_OR_FOLDER] [--connection NAME] [--storage-options JSON]
                 [--block-size 5000] [--cache-blocks 32] [--duckdb-memory 512MB] [--reset-layout]
parquet-profiler --compare A B [--only-diffs] [--connection NAME]   # print schema differences, no window
parquet-profiler TABLE_FOLDER --as-of VERSION_OR_TIME                # open an older Delta/Iceberg version
parquet-profiler PATH --rules quality.rules [--only-problems]           # run quality rules, no window
parquet-profiler PATH --partitions [--small-mb 32] [--large-mb 1024]    # partition sizes, no window
parquet-profiler TABLE_FOLDER --history                                 # versions of a table, no window
parquet-profiler PATH --advise [--tool pyarrow|duckdb|spark]            # write advice with code, no window
parquet-profiler --diff A B --key id [--ignore col,…] [--tolerance 0.01] [--as-of-a V] [--as-of-b V]
                 [--connection-b NAME] [--limit 20] [--export diff.parquet]  # row-level diff, no window
parquet-profiler PATH --pii [--sample-rows 10000] [--only-problems]     # personal data scan, no window
parquet-profiler --drift FOLDER_OR_GLOB [--order path|mtime] [--only-breaking] [--connection NAME]
parquet-profiler --list-connections
parquet-profiler s3://bucket/folder/ --connection NAME --ls [--all]       # list a folder, no window
parquet-profiler --connection NAME --ls                                  # list the connection's buckets
```

`--compare` exits with 0 when the schemas match and 1 when they differ, `--drift` exits
with 1 when it finds a breaking change, and `--rules` with 1 when an error-level rule fails
(2 on errors for all of them), so each can guard a pipeline step. `--connection` and `--as-of`
work with all of them.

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

### Folders and partitioned tables

**File > Open folder** (`Ctrl+Shift+O`), or a folder path or URL anywhere a file is accepted:

```bash
parquet-profiler ./warehouse/sales                        # every .parquet file below it
parquet-profiler "s3://lake/sales/year=2024/*/*.parquet"  # a glob
```

Folder names of the form `key=value` become columns (hive partitioning); values that are all
whole numbers become `BIGINT`, the rest text, and `__HIVE_DEFAULT_PARTITION__` is null (with
DuckDB 2.0 or newer; older DuckDB keeps it as that text, and the app follows suit). A filter
on a partition column (`year = 2024`) skips the other folders' files entirely. Files are read in
name order, so row numbers run through the first file, then the second, and so on. The table
structure panel shows the file count and total size; the Row groups panel lists the row groups
of every file in that order. Opening reads every file's footer (16 at a time), which takes a
moment for thousands of remote files.

### Delta Lake and Iceberg tables

Open the table's folder (the one holding `_delta_log/` for Delta Lake, or `metadata/` for
Iceberg) with **File > Open folder** or **Open URL**, e.g. `s3://lake/warehouse/orders` with a
MinIO connection. The app notices the table format by itself. For Iceberg you can also open a
specific `…/metadata/00012-….metadata.json` file. Iceberg needs one extra package:
`pip install -e ".[iceberg]"` (it is `fastavro`, for the Avro manifests); Delta Lake needs nothing.

What you see is exactly the snapshot's data files, as the table's log lists them: files that
were deleted, replaced by an update or compacted away are left out, even though they still sit
in the folder. The window title and status bar say which version you are looking at.

**File > Table history** (`Ctrl+Shift+H`) lists the versions (Delta) or snapshots (Iceberg),
newest first, with time, operation (WRITE, DELETE, MERGE, append, overwrite, …) and what changed
(rows written or deleted, files added or removed). Double-click one to open the table as it was
then; type a date or time (`2026-12-01` or `2026-12-01T09:30`, in your local time) to get the
version that was current at that moment. **Open latest** goes back. From the command line:
`--history`, and `--as-of 12` or `--as-of 2026-12-01T09:30` for every other command.
Time travel only reaches versions whose files still exist (a `VACUUM` or snapshot expiry
removes old ones, and old Delta log files are cleaned up after a while).

Partition columns of a Delta table are filled from the log, so they work even when the files
don't sit in `key=value` folders. Iceberg's partitions are hidden (the columns are in the files
already), and the Partitions panel shows them with readable values (`ts_day = 2023-11-14`).

#### Deleted rows (deletion vectors and merge-on-read)

Some engines delete or update rows **without rewriting the data file**. They write down which
rows of the file no longer count, and every reader has to leave those rows out:

* **Delta Lake deletion vectors** (Databricks, Spark with `delta.enableDeletionVectors`): a
  compressed bitmap of deleted row positions per file, inline in the log or in a
  `deletion_vector_….bin` file next to the data.
* **Iceberg merge-on-read deletes** (Spark with `write.delete.mode=merge-on-read`, Flink,
  Trino): *position delete files* (this file, this row) and *equality delete files* (every row
  with `id = 7` written before the delete). An equality delete only touches rows written earlier
  and in the same partition, and a null matches a null, as the Iceberg spec says.

The app applies all of them when it opens a snapshot, so the deleted and superseded rows are
hidden from the table, **Go to row**, filters and sorts, exports, deep profiles, row-group scans,
key skew, quality rules, the partition view, the personal data scan, write advice samples and
**Compare data** (diffing two versions shows the deleted rows as *removed*). The filter bar and
status bar say how many rows are hidden, e.g. *8 rows (2 deleted rows hidden (1 deletion
vector))*, and **Table history** shows it too. Row numbers count live rows only, so they match
between the table, a filtered view and the Row groups panel.

How: deletion vectors and position deletes are read straight into a sorted list of row
positions per file. Equality deletes are turned into positions once, when the table opens, by
a DuckDB scan of just their key columns in the data files they can touch. The block reader then
drops those positions from each batch it decodes, and every DuckDB query (filters, profiles,
rules, diff…) leaves them out with an anti join against a small local Parquet file of
`(file, position)` pairs. A damaged or missing deletion vector (bad checksum, vacuumed file)
is refused with a message instead of showing deleted rows.

Not supported yet, and refused with a message rather than shown wrong:

* Delta tables with **column mapping**, and tables using other reader features the app doesn't
  know. Open a version from before, or rewrite the table.
* Iceberg v3 **deletion vectors** (Puffin files). Open an older snapshot, or rewrite the data
  files (`rewrite_data_files`).
* Iceberg data files in ORC or Avro (only Parquet). Columns renamed in Iceberg after files were
  written show as empty in those older files.

### Partitions

The **Partitions** panel (`Ctrl+6`) groups the files of a folder or table by partition and shows,
for each, the number of files, rows, total size, average/smallest/largest file and flags:

| Flag | Meaning |
| --- | --- |
| *small files* | Files under the small-file limit (32 MB by default). Many small files make every query slow: compact them into files of about 128 MB to 1 GB. |
| *oversized* | Files over the oversized limit (1 GB by default): one task has to read the whole file. |
| *empty* | Files with no rows. |
| *Nx median rows* | A partition with at least 10 times the rows of the median partition (skew). |

Change the limits in the panel (or `--small-mb` / `--large-mb`). Select a partition to see its
files; double-click it to filter the table to it (when its keys are columns). Plain folders are
grouped by sub-folder. Nothing but footers and the file listing is read.

### Quality rules

The **Quality rules** panel (`Ctrl+7`) has a rules editor on the left and results on the right.
One rule per line; `#` starts a comment:

```text
not_null id, city              # no nulls in these columns
unique order_id                # no repeated values (several columns: a composite key)
unique order_id, line_no
check amount > 0               # any SQL condition every row must meet
check status IN ('new', 'paid', 'shipped')
null_pct email <= 5            # at most 5% nulls
rows >= 1                      # rows per file (>=, <=, >, <, =)
columns id, amount, city       # these columns exist in every file (footer only)
warn: check discount < 0.5     # "warn:" makes a failure a warning instead of an error
```

**Run rules** (`Ctrl+Shift+R`) checks every rule against every file and against the whole table
(for `unique`, a key repeated across two files fails the table but not either file, and the
report shows a few example keys). One scan of the data covers all rules except `unique`, which
needs a scan each. *Only problems* hides the passes. Double-click a failing result to filter the
table to the rows that break it (for one file or the whole table). **Save…/Load…** keep rule sets
in `.rules` files; the last rules are remembered.

A `check` follows SQL: a row where the condition is NULL (say `amount` is null) doesn't fail it;
add `not_null amount` for that. A column missing from a file reads as null there.

From the command line, for scheduled checks or CI:

```bash
parquet-profiler s3://lake/orders/ --connection minio-docker --rules orders.rules --only-problems
echo $?   # 0 all error-level rules passed, 1 something failed, 2 the check itself failed
```

### Compare data

**File > Compare data** (`Ctrl+Shift+K`) compares the rows of two sides. Each side is a file,
folder, glob or Delta Lake / Iceberg table (local or remote, with its own saved connection), and
for a table you can type a version or a time. Side A starts as the open file.

- **Key columns**: the column(s) that identify a row on both sides, e.g. `id` or
  `order_id, line_no`. They must be unique on each side; if not, the app says which value repeats.
  Null keys match null keys.
- **Ignore**: columns not to compare, e.g. `updated_at, load_ts`.
- **Tolerance**: numbers that differ by no more than this count as equal.

The result has four tabs: **Changed** (key, column, value in A, value in B), **Added** (rows only
in B), **Removed** (rows only in A) and **Columns** (how many rows changed in each column).
Columns that only one side has are listed but not compared; a column whose type changed (say a
number that became text) is compared by its text. The first 1,000 rows of each kind are shown;
**Export differences** writes all of them to Parquet or CSV with one `change` column plus
`<column>__a` / `<column>__b` pairs.

To compare two versions of a Delta or Iceberg table, open it, go to **File > Table history**,
select a version and press **Compare data with shown…**.

Both sides are read once by DuckDB and only the differences are kept, in a temporary database
that spills to disk, so big tables don't need to fit in memory. Both sides on the same kind of
remote storage (two `s3://` paths) must use the same connection.

```bash
parquet-profiler --diff s3://lake/orders/ s3://lake/orders/ --as-of-a 12 --key order_id \
    --connection minio-docker --ignore updated_at --export changes.parquet
echo $?   # 0 no differences, 1 differences, 2 the comparison itself failed
```

### Personal data

The **Personal data** panel (`Ctrl+9`; **Data > Scan for personal data**, `Ctrl+Shift+I`)
checks every text and whole-number column on a sample of rows (10,000 by default, taken from row
groups spread over the whole file or folder) and flags columns whose values look like:

| Kind | How it is recognised |
| --- | --- |
| Email address, UPI ID | shape (`name@domain.tld`, `name@bank`) |
| Indian mobile number | `+91`/`0` prefix optional, 10 digits starting 6–9; plain numbers only in a column named like `phone` or `mobile` |
| Aadhaar number | 12 digits (spaces or dashes allowed) **and** a valid Verhoeff check digit, so random 12-digit numbers aren't flagged. Masked Aadhaar (`XXXX XXXX 1234`) is reported separately |
| PAN | `AAAPA9999A`, with a valid holder-type letter |
| GSTIN | 15 characters containing a PAN |
| Payment card | 13–19 digits **and** a valid Luhn check digit |
| International phone, IP address | shape |
| Passport, Voter ID (EPIC), IFSC | shape, only when the column name agrees (these shapes are too common otherwise) |
| Singapore NRIC / FIN | `S`/`T`/`F`/`G`/`M` + 7 digits + letter, **and** a valid check letter |
| Malaysia MyKad (NRIC) | `YYMMDD-PB-####` (dashes optional) with a real birth date **and** a known place-of-birth code |
| Thailand national ID | 13 digits (dashes or spaces allowed), first digit 1–8, **and** a valid check digit |
| Philippines PhilSys (PSN/PCN), SSS, TIN, UMID (CRN), PhilHealth | their usual digit layouts, only when the column name agrees (`psn`, `sss`, `tin`, `umid`, `philhealth`, …), because they have no public check digit |
| Name, date of birth, address, bank account, gender, national ID | column name only (low confidence) |

**Confidence**: *high* when most sampled values match (for government and financial IDs, half
of them, or the column name agrees); *medium* for a partial match or data that is not personal on
its own (GSTIN, IFSC, IP address, masked Aadhaar); *low* when only the column name suggests it.
Examples are always masked (`ra***@gmail.com`, `XXXX XXXX 0123`, `ABC****Z`), and nothing is sent
anywhere. Double-click a finding to filter the table to the rows that match. `--pii` exits with 1
when it finds anything with medium or high confidence, so it can guard a pipeline.

### Write advice

The **Write advice** panel (`Ctrl+8`; **Data > Write advice**, `Ctrl+Shift+W`) looks at how a
file, folder or table is written and tells you what to change the next time it is written.
Pick a tip on the left to see why, and the code for PyArrow, DuckDB or Spark on the right;
**Copy code** puts it on the clipboard. The last entry, **Rewrite recipe**, applies every tip in
one go and writes next to the original (`…_optimized`), so nothing is overwritten.

| Check | How it is measured | Typical advice |
| --- | --- | --- |
| Row group size | Footers: compressed size and rows per row group | Small groups (under 16 MB) or one huge group per file: aim for about 128 MB, with the row count worked out for your data |
| Compression | A sample of up to 100,000 rows re-encoded in memory with the current codec and with zstd | "zstd would make it about 25% smaller" (only when it saves 10% or more) |
| Dictionary encoding | Text columns written without a dictionary that repeat few values; the sample is encoded both ways | Turn the dictionary on for those columns |
| Sort order | Footer min/max: how much of a column's range each row group covers | Sort by a date/time or low-cardinality column so filters skip row groups; says when the data is already ordered |
| Partition columns | Data under 1 GB: don't partition. Existing partitions: their sizes. Otherwise DuckDB counts distinct values of candidate columns over all rows | A column (or the date of a timestamp) whose partitions stay at 256 MB or more; warns about columns that would give tiny partitions; coarser partitions when they are too fine |
| Small files | File listing | Compact into files of about 256 MB |
| Statistics | Footers | Write min/max statistics when they are missing |

Notes:

- The code uses forward slashes in paths, which work on Windows too (`C:/data/x.parquet`).
- For remote data the code shows where the endpoint goes (MinIO: `ENDPOINT`, `fs.s3a.endpoint`)
  but never contains your keys; DuckDB reads them from `AWS_ACCESS_KEY_ID` and
  `AWS_SECRET_ACCESS_KEY` in the environment.
- The PyArrow version loads the data into memory; for data bigger than RAM use DuckDB or Spark.
- For Delta Lake the PyArrow tab uses the `deltalake` package (`optimize.compact` /
  `optimize.z_order`); for Iceberg it sets table properties, sort order and partition spec with
  `pyiceberg`, and Spark rewrites the files (`rewrite_data_files`).

```bash
parquet-profiler s3://lake/orders/ --connection minio-docker --advise --tool duckdb
```

### Schema drift report

**Data > Schema drift report** (`Ctrl+Shift+D`) answers "which file changed the schema, and does
it matter?" for a folder or glob. It reads only the footer of each file (16 at a time), so it is
quick even on remote storage, and works with saved connections:

```bash
parquet-profiler --drift s3://lake/orders/ --connection minio-docker --order mtime
```

Files are put in order, by path (the default, which follows partition folders such as
`day=2024-01-05`) or by last-modified time (which follows when they were written; on S3/MinIO
that is the upload time, so a bulk copy gives them all about the same time), and each file
is compared with the one before it. Every change is listed with the file that introduced it,
its modified time and a verdict:

| Verdict | Changes |
| --- | --- |
| **safe** evolution | new nullable column (older files read it as null) · widened type (`int8/16/32` → `int64`, `float` → `double`, unsigned to a wider signed type) · column now allows nulls |
| **breaking** drift | dropped column · narrowed type (`int64` → `int32`, `double` → `float`) · incompatible type (`int64` → `string`) · column now NOT NULL · new NOT NULL column · *possible rename*: a column gone and another of the same type new in the same file |

Struct members are checked one by one (`address.zip`); a whole new or dropped struct counts as
one change. A change that is later undone shows twice (where it appears and where it goes
away), so a single odd file stands out. The lower table lists the **schema versions**: how many
files share each schema, and the first and last file with it. Changing the order re-sorts
without reading the footers again; **Copy as text** gives the same report as the command line.

When you open a folder whose files don't all share one schema, the status bar shows
*⚠ N schema versions across M files* with a link to the report, which then opens at once from
the footers already read. If the files can't be read together at all (say a column is a number
in some files and text in others), the app says so and offers the report instead.

### Cloud storage and saved connections

With no connection chosen, credentials come from the usual places (AWS profile or env vars,
`gcloud auth`, `az login`). Extra fsspec options can be passed in **File > Open URL** or on the
command line:

```bash
parquet-profiler s3://my-bucket/events/2024.parquet --storage-options '{"profile": "analytics"}'
parquet-profiler s3://public-bucket/file.parquet --storage-options '{"anon": true}'
parquet-profiler gs://my-bucket/file.parquet
parquet-profiler "abfs://container@account.dfs.core.windows.net/file.parquet"
parquet-profiler https://example.com/data/file.parquet
```

Only the footer and the blocks you look at are downloaded (HTTP range requests).

**Saved connections** (File > Connections, or *Manage…* in Open URL) keep the settings for a
store under a name, so you pick the name instead of typing options:

| Type | Settings |
| --- | --- |
| MinIO / S3-compatible | endpoint (`host:port`), HTTPS on/off, verify TLS certificate, path-style addressing, region, access key, secret key |
| Amazon S3 | AWS profile, region, access key ID, secret key, session token, anonymous, requester pays |
| Google Cloud Storage | project, service account JSON file, anonymous |
| Azure Blob / Data Lake | storage account, account key, SAS token, connection string, or `az login` / managed identity |

**Test connection** lists the buckets (or a bucket you name) so you know it works before
saving. Then open `s3://bucket/path` with that connection selected, or from the command line:
`parquet-profiler s3://lake/sales/ --connection minio-docker`.

#### Bucket browser

You don't have to know the path. In **File > Open URL**, pick the connection and press
**Browse…**:

* The browser starts at the list of buckets (Azure: containers) those credentials can see, or
  at the folder of the URL you already typed. **Buckets** at the top goes back there, the up
  arrow (or `Backspace`) goes up one folder, `F5` lists again, and you can type a path in the
  location box and press Enter.
* Each level is one listing request, so even a bucket with millions of objects answers quickly.
  Folders come first, then files in natural order (`part-9` before `part-10`), with size and
  modified time. `_SUCCESS`, `_delta_log`, `.crc` and other `_`/`.` names are hidden unless you
  tick **Show _ and . files**. The filter box narrows a big folder.
* Parquet files are marked, and folders that are **Delta Lake or Iceberg tables** are labelled
  as such (checked in the background, for up to 200 folders per level). Inside a table folder a
  green line says so.
* Double-click a folder to go in; double-click a Parquet file or a table to choose it. **Open**
  chooses the selected file, folder (all its Parquet files as one table) or table, or the
  folder you are in when nothing is selected. The URL lands in the Open dialog; press **Open**.
* With no connection chosen, type `s3://`, `gs://` or `abfs://` and a bucket first: the browser
  then uses your environment's credentials. Extra storage options (JSON) are applied too.

From a terminal, `--ls` prints the same listing:

```bash
parquet-profiler --connection minio-docker --ls                  # the buckets
parquet-profiler s3://lake/warehouse/ --connection minio-docker --ls
#   Delta Lake table                                 orders/
#   Iceberg table                                    events/
#   Folder                                           raw/
#   Parquet file          48.2 MB  2026-12-01 09:12  snapshot.parquet
```

Where the secrets go:

* The settings (endpoint, region, …) are saved in `connections.json` in your settings folder
  (`~/.config/parquet-profiler` on Linux, `~/Library/Application Support/parquet-profiler` on
  macOS, `%APPDATA%\parquet-profiler` on Windows; `PARQUET_PROFILER_CONFIG_DIR` overrides it).
  **Keys and passwords are never written there.**
* A secret you type goes to the operating system's keychain via
  [keyring](https://pypi.org/project/keyring/): macOS Keychain, Windows Credential Locker, or
  Secret Service / KWallet on Linux.
* Type `env:NAME` in a secret field instead to read it from environment variable `NAME` every
  time (handy for CI or a shared machine): e.g. `env:MINIO_ROOT_PASSWORD`.
* With no usable keychain (some headless Linux boxes), a typed secret is kept only until you
  quit, and the dialog says so.
* Recent files remember the connection's name, never the options or keys.

### MinIO

[MinIO](https://min.io) speaks the S3 API, so it is opened with `s3://` URLs and a **MinIO /
S3-compatible** connection that tells the app where the server is. Install the S3 back-end once:
`pip install -e ".[minio]"` (it is `s3fs`, 2023.12 or newer; the old 0.4.x releases fail with
"unexpected keyword argument 'endpoint_url'", fixed by
`python -m pip install --upgrade "s3fs>=2023.12" "fsspec>=2023.12"`).

1. **File > Connections > New**, type *MinIO / S3-compatible*.
2. **Endpoint**: the server's **S3 API** address as `host:port`, e.g. `localhost:9000` or
   `minio.mycompany.lan:9000`.
3. **Use HTTPS**: on if the server has TLS (`https://`), off for plain `http://`. Turn **Verify
   TLS certificate** off only for a self-signed test certificate.
4. **Path-style addressing**: leave it on (MinIO serves `http://host/bucket/key`).
5. **Region**: leave `us-east-1` unless your MinIO sets `MINIO_REGION`.
6. **Access key / Secret key**: a MinIO user and password, or an access key made in the MinIO
   console.
7. **Test connection**, **Save**, then **File > Open URL** with `s3://bucket/path/file.parquet`
   (or a folder) and the connection selected.

Any other S3-compatible store (Ceph RGW, SeaweedFS, Garage, Cloudflare R2, Wasabi, …) works
the same way with its own endpoint.

### MinIO running in Docker

The rule of thumb: **the app needs to reach MinIO's S3 API port (9000 by default)**. Port 9001 is
only the web console for people; pointing the app at it fails.

**MinIO in Docker, app on your computer** (the usual case). Publish port 9000 when you start the
container, then use `localhost:9000`:

```bash
docker run -d --name minio -p 9000:9000 -p 9001:9001 \
  -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=change-me-please \
  -v ~/minio-data:/data \
  <minio-image> server /data --console-address ":9001"
```

or in `docker-compose.yml`:

```yaml
services:
  minio:
    image: <minio-image>
    command: server /data --console-address ":9001"
    ports: ["9000:9000", "9001:9001"]
    environment:
      MINIO_ROOT_USER: minioadmin
      MINIO_ROOT_PASSWORD: change-me-please
    volumes: ["./minio-data:/data"]
```

MinIO's own `minio/minio` image on Docker Hub is no longer updated (MinIO moved the community
edition to source-only releases in late 2025), so use the image your team already runs, a
maintained community build, or your organization's registry for `<minio-image>`.

Connection: endpoint `localhost:9000`, HTTPS off, path-style on, access key `minioadmin`, secret
key the `MINIO_ROOT_PASSWORD` (or better, `env:MINIO_ROOT_PASSWORD`).

* Find the right port with `docker ps`: in `0.0.0.0:9000->9000/tcp` the **left** number is the one
  to use. If you mapped `-p 19000:9000`, the endpoint is `localhost:19000`.
* MinIO on another machine (or a VM): use that machine's name or IP, e.g. `192.168.1.20:9000`,
  and make sure its firewall lets port 9000 through.
* **Docker Desktop and WSL2**: `localhost:9000` works from Windows and macOS. From inside WSL to a
  Docker Desktop container, `localhost` usually works too; if not, use `host.docker.internal:9000`.

**The app also runs in a container** (e.g. a dev container). `localhost` there means the app's
own container, not MinIO's. Put both on the same Docker network and use MinIO's container name:

```bash
docker network create lake
docker network connect lake minio
# start the app's container with --network lake, then use endpoint  minio:9000
```

In Docker Compose every service is already on a shared network: the endpoint is the service
name, e.g. `minio:9000`. From a container to MinIO published on the host, use
`host.docker.internal:9000` (add `--add-host=host.docker.internal:host-gateway` on Linux).

**Creating a bucket and uploading files**: in the console at http://localhost:9001 (log in with the
root user), or with MinIO's `mc` client:

```bash
mc alias set local http://localhost:9000 minioadmin change-me-please
mc mb local/lake
mc cp --recursive ./warehouse/sales local/lake/sales
```

Then open `s3://lake/sales/` with the connection.

**When it doesn't connect** (the Test button shows the error):

| Message mentions | Likely cause |
| --- | --- |
| *Could not connect*, *Connection refused*, timeout | Container not running (`docker ps`), wrong port, or port 9001 instead of 9000. From another container, `localhost` instead of the container name. |
| *SSL*, *wrong version number* | HTTPS is on but MinIO serves plain HTTP (or the reverse). |
| *certificate verify failed* | Self-signed certificate: add it to your system's trust store, or turn off *Verify TLS certificate* for testing. |
| *InvalidAccessKeyId*, *SignatureDoesNotMatch*, *Access Denied* | Wrong access key or secret key, or the user has no policy for that bucket. |
| *NoSuchBucket* | Bucket name typo, or it does not exist yet (`mc mb`). |
| Works in a browser but not in the app | A company proxy (`HTTP_PROXY`/`HTTPS_PROXY`) catches the request. Add the MinIO host to `NO_PROXY`, e.g. `NO_PROXY=localhost,127.0.0.1,minio`. |

### Files inside a container

Files sitting on a container's own disk (not in MinIO) need to be made visible to the app:

* **Bind mount / volume** (best for large files): start the container with
  `-v /host/dir:/data` and open `/host/dir/file.parquet`. For an existing named volume,
  `docker volume inspect <name>` shows its host path (Linux).
* **Copy it out**: `docker cp <container>:/path/file.parquet ./data/`.
* **Kubernetes**: `kubectl cp <pod>:/path/file.parquet ./data/file.parquet`.
* **Expose it over HTTP or object storage** from the container (MinIO as above, or
  `python -m http.server`) and open the `http://` / `s3://` URL. Remote files are streamed, not copied.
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

* `core/source.py` resolves a path or URL to an fsspec filesystem; a folder or glob becomes a
  dataset (its Parquet files and hive partition columns). For a table with deleted rows its
  `scan_sql()` wraps the files in an anti join, so every DuckDB feature leaves them out.
* `core/deletes.py` reads Delta deletion vectors (Z85, RoaringBitmap, checksums) and Iceberg
  position and equality delete files into sorted row positions per file.
* `core/browse.py` lists buckets and folders for the bucket browser and `--ls`.
* `core/connections.py` holds saved connections, turns them into fsspec options and keeps
  secrets in the keychain (`keyring`) or environment variables.
* `core/schema_diff.py` compares two schemas; `core/drift.py` builds the drift report from the
  footers of a folder's files.
* `core/tables.py` reads Delta Lake logs and Iceberg metadata to find a snapshot's files and the
  table history; `core/partitions.py` builds the partition view; `core/rules.py` parses and runs
  quality rules with DuckDB; `core/advice.py` measures the layout and writes the write-side
  advice and its PyArrow, DuckDB and Spark code; `core/data_diff.py` runs the row-level diff;
  `core/pii.py` holds the personal-data detectors.
* `core/reader.py` (`ParquetReader`) reads only the footer(s) on open (for a dataset, every file's
  footer, and its row groups are numbered across files), maps a row number to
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
  `row_group_panel.py`, `skew_panel.py`, …), the histogram widget, `type_colors.py` (color dots, tints, legend),
  `connections_dialog.py`, `open_dialog.py`, `compare_dialog.py`, `drift_dialog.py`, `history_dialog.py`,
  `partition_panel.py`, `rules_panel.py`, `advice_panel.py`, `pii_panel.py`, `data_diff_dialog.py` and
  `bucket_browser.py`.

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
scripts), partitioned folders and globs (pruning, mixed schemas, row numbering across files),
saved connections and secrets (keychain, `env:` references, no secrets in the settings file),
schema comparison, schema drift (every verdict, path and modified-time order, S3/MinIO),
Delta Lake and Iceberg tables (written by `deltalake` and `pyiceberg`, every version, time travel,
partition values from the log, refusals; also on S3/MinIO), deleted rows (a Delta table with a
deletion vector written by Databricks/Spark, hand-built deletion vectors stored inline, on disk and
with partitions, Iceberg position deletes checked against pyiceberg's own reader, equality deletes
with sequence numbers, nulls and partitions; every feature sees live rows only), the bucket browser
(local folders, buckets and folders on S3/MinIO, table detection, errors), partitions, quality rules
and the GUI (headless).

`tests/fixtures/delta-dv-small` is a 10-row Delta table with a deletion vector, copied from the
[delta-rs](https://github.com/delta-io/delta-rs) test data (Apache 2.0).

The MinIO tests run against [moto](https://github.com/getmoto/moto)'s local S3 server, which
speaks the same S3 API on an `http://` endpoint with path-style addressing. To run them against
a real MinIO instead (for example one in Docker):

```bash
PP_MINIO_ENDPOINT=localhost:9000 PP_MINIO_ACCESS_KEY=minioadmin PP_MINIO_SECRET_KEY=change-me-please \
  QT_QPA_PLATFORM=offscreen pytest -q tests/test_connections.py
```

They create a bucket called `pp-test-lake` and remove it again. They pass with DuckDB 1.3, 1.4
and 2.0 (1.3 or newer is required).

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
* For a folder, footer statistics follow the first file's columns: a column that only later
  files have is left out of the footer stats (it still shows in the table, profiles and filters).
  Partition columns have no footer stats either; profile them instead.
* Opening a folder reads every footer up front; tens of thousands of remote files take a while.
  Open a sub-folder or a glob to look at part of it.
* Files whose types cannot be combined (say `id` is a number in one file and text in another)
  can't be opened together; the **Schema drift report** shows which file differs.
* Drift checks compare types, nullability and names only, not Parquet field IDs or metadata, so
  "possible rename" is a guess based on a dropped and an added column of the same type.
* Write advice measures compression and dictionary savings on a sample from the first files;
  data that changes a lot from file to file may save more or less than shown.
* The personal data scan checks a sample, so a column with only a few personal values among
  many others can be missed. It recognises Indian IDs and common formats; it isn't a full
  data-protection audit. Double-clicking a finding filters by shape only, so it can also show
  rows whose check digit is wrong. A MyKad stored as a number loses its leading zero (people
  born in 2000–2009) and isn't recognised; store IDs as text.
* Data diff needs unique keys on both sides, and shows nested values (lists, structs) as text.
* The bucket browser lists one folder level at a time and shows at most 5,000 entries at once
  (use the filter box for bigger folders). It marks table folders for the first 200 sub-folders
  of a level; the rest still open fine as tables.
* For a table with deleted rows, footer-based numbers describe the files as written, deleted rows
  included: the Statistics panel's footer stats and the footer columns of the Row groups panel.
  Row counts everywhere else, deep profiles, scans and filters count live rows only.
* Iceberg equality deletes are resolved when the table opens by scanning their key columns in
  the data files they can affect; a table with many equality deletes over a lot of data takes a
  while to open. Equality deletes on nested
  fields aren't supported.

## Roadmap

1. ~~Filter bar using SQL `WHERE` via DuckDB, with row-group pruning~~ (v0.2)
2. ~~Background sort~~ (v0.2); search within a column
3. ~~Histograms and value distributions~~ (v0.3)
4. ~~Row-group view with per-group stats; data quality report~~ (v0.3)
5. ~~Open a partitioned folder or dataset as one table; compare two schemas~~ (v0.5)
6. ~~Export the current view to CSV or Parquet~~ (v0.2); Excel; ~~save the profile as HTML~~ (v0.3)
7. ~~Saved connection profiles~~ (v0.5, with MinIO); ~~profile the filtered view~~ (v0.3); ~~browse buckets in the open dialog~~ (v0.10)
8. ~~Find skewed keys~~ (v0.4); compare two profiles (two files, or the same file before and after a filter)
9. ~~Schema drift report for folders~~ (v0.6)
10. ~~Quality rules; partition view; Delta Lake and Iceberg tables with time travel~~ (v0.7); ~~deletion vectors and merge-on-read deletes~~ (v0.10); Delta column mapping; Iceberg v3 deletion vectors
11. ~~Write-side advice with code for PyArrow, DuckDB and Spark~~ (v0.8)
12. ~~Row-level data diff (files, folders, table versions); personal data scan~~ (v0.9); masking recipes

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE). Copyright 2026 Gooseberry.

The libraries the app uses keep their own licenses (Apache 2.0, MIT, BSD and, for PySide6,
LGPL 3.0); they are listed in [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md), which also
explains what the LGPL asks of you if you ever ship a bundled executable.
