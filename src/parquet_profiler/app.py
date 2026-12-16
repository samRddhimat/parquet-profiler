"""Command-line entry point: ``parquet-profiler [PATH_OR_URL]``."""

from __future__ import annotations

import argparse
import json
import sys


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="parquet-profiler", description="Browse and profile huge Parquet files.")
    p.add_argument("path", nargs="?",
                   help="file, folder or glob: local path or URL (s3://, gs://, abfs://, https://)")
    p.add_argument("--storage-options", default="", help='fsspec options as JSON, e.g. \'{"anon": true}\'')
    p.add_argument("--connection", "-c", default=None,
                   help="name of a saved connection (File > Connections), e.g. for MinIO")
    p.add_argument("--list-connections", action="store_true", help="print the saved connections and exit")
    p.add_argument("--compare", nargs=2, metavar=("A", "B"),
                   help="print the schema differences of two files or folders and exit (no window)")
    p.add_argument("--only-diffs", action="store_true", help="with --compare: hide fields that match")
    p.add_argument("--drift", metavar="FOLDER_OR_GLOB",
                   help="print which file changed the schema of a folder, and whether it is safe, then exit")
    p.add_argument("--order", choices=["path", "mtime"], default="path",
                   help="with --drift: order files by path (default) or by modified time")
    p.add_argument("--only-breaking", action="store_true", help="with --drift: list only breaking changes")
    p.add_argument("--block-size", type=int, default=5_000, help="rows per block loaded on demand (default 5000)")
    p.add_argument("--cache-blocks", type=int, default=32, help="blocks kept in memory (default 32)")
    p.add_argument("--duckdb-memory", default="512MB",
                   help="RAM DuckDB may use for filters, sorts and exports before spilling to temp disk (default 512MB)")
    p.add_argument("--reset-layout", action="store_true", help="ignore the saved window layout")
    args = p.parse_args(argv)
    opts = json.loads(args.storage_options) if args.storage_options else None

    if args.list_connections or args.compare or args.drift:
        return _headless(args, opts)

    from PySide6.QtWidgets import QApplication

    from .ui.main_window import MainWindow

    app = QApplication(sys.argv[:1])
    app.setApplicationName("Parquet Profiler")
    app.setOrganizationName("parquet-profiler")
    win = MainWindow(block_size=args.block_size, cache_blocks=args.cache_blocks, duckdb_memory=args.duckdb_memory)
    if not args.reset_layout:
        win.restore_layout()
    win.show()
    if args.path:
        win.open_path(args.path, opts, connection=args.connection)
    return app.exec()


def _headless(args, opts) -> int:
    from .core.connections import KINDS, ConnectionStore, merge_options, redact
    from .core.schema_diff import compare_schemas, format_text, load_schema

    store = ConnectionStore()
    if args.list_connections:
        names = store.names()
        if not names:
            print(f"No saved connections ({store.path}).")
        for n in names:
            c = store.get(n)
            settings = {k: v for k, v in c.settings.items() if v not in ("", None)}
            print(f"{n}  ({KINDS[c.kind]})  {json.dumps(redact(settings))}")
        return 0
    try:
        full = merge_options(store.storage_options(args.connection), opts or {}) if args.connection else (opts or {})
        if args.drift:
            from .core.drift import format_text as drift_text, scan

            report = scan(args.drift, full, args.order)
            print(drift_text(report, args.only_breaking))
            return 1 if report.breaking else 0
        a, b = args.compare
        rows = compare_schemas(load_schema(a, full), load_schema(b, full))
    except Exception as exc:  # noqa: BLE001
        print(f"error: {exc}", file=sys.stderr)
        return 2
    print(format_text(rows, a, b, only_diffs=args.only_diffs))
    return 0 if all(not r.differs for r in rows) else 1


if __name__ == "__main__":
    raise SystemExit(main())
