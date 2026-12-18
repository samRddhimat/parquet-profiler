# Third-party notices

Parquet Profiler is licensed under the Apache License 2.0 (see `LICENSE` and `NOTICE`).
It does not include copies of the libraries below: `pip` installs them separately, each under
its own license. The licenses listed are those the projects publish on PyPI.

## Runtime dependencies

| Library | Used for | License |
| --- | --- | --- |
| [pyarrow](https://arrow.apache.org/) | Reading Parquet files | Apache License 2.0 |
| [DuckDB](https://duckdb.org/) (`duckdb`) | Filters, sorts, exports and profiles | MIT |
| [fsspec](https://filesystem-spec.readthedocs.io/) | Local, cloud and HTTP file access | BSD 3-Clause |
| [PySide6](https://doc.qt.io/qtforpython-6/) (Qt for Python, with `shiboken6`) | The desktop user interface | LGPL 3.0 (or GPL 2.0 / GPL 3.0, or a commercial Qt license) |
| [psutil](https://github.com/giampaolo/psutil) | Showing the app's memory use | BSD 3-Clause |
| [keyring](https://github.com/jaraco/keyring) | Keeping connection secrets in the system keychain | MIT |

## Optional extras (`pip install -e ".[cloud]"`, `".[minio]"` installs only s3fs)

| Library | Used for | License |
| --- | --- | --- |
| s3fs | `s3://` | BSD 3-Clause |
| gcsfs | `gs://` | BSD 3-Clause |
| adlfs | `abfs://`, `az://` | BSD 3-Clause |
| aiohttp | `http(s)://` | Apache License 2.0 (with MIT-licensed parts) |
| requests | `http(s)://` | Apache License 2.0 |
| [fastavro](https://github.com/fastavro/fastavro) (`".[iceberg]"`) | Reading Iceberg manifests | MIT |

## Development only (`pip install -e ".[dev]"`)

| Library | Used for | License |
| --- | --- | --- |
| pytest | Tests | MIT |
| numpy | Sample data and tests | BSD 3-Clause (with some parts under other permissive licenses) |
| s3fs | MinIO / S3 tests | BSD 3-Clause |
| [moto](https://github.com/getmoto/moto) | Local S3 server standing in for MinIO in the tests | Apache License 2.0 |
| [deltalake](https://github.com/delta-io/delta-rs) | Writing Delta Lake tables for the tests | Apache License 2.0 |
| [pyiceberg](https://py.iceberg.apache.org/) | Writing Iceberg tables for the tests | Apache License 2.0 |
| [pyroaring](https://github.com/Ezibenroc/PyRoaringBitMap) | Writing Delta deletion vectors for the tests | MIT |

## Test data

`tests/fixtures/delta-dv-small` (a 10-row Delta Lake table with one deletion vector, written by
Databricks Runtime) is copied unchanged from the test data of
[delta-rs](https://github.com/delta-io/delta-rs) (`crates/test/tests/data/table-with-dv-small`),
Apache License 2.0, Copyright (2020) QP Hou and a number of other contributors.
It is used only by the tests.

## About PySide6 (LGPL)

Installing PySide6 from PyPI next to this app, as the README describes, is the normal way to use
it under the LGPL: people can replace or upgrade PySide6 themselves. If you ever ship a bundled
executable (for example with PyInstaller), you must still let users replace the Qt/PySide6
libraries (dynamic linking is the usual way), include the LGPL 3.0 text and a notice that the
app uses Qt for Python, and say where to get its source code. This is a summary, not legal advice.
