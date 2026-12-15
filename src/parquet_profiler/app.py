"""Command-line entry point: ``parquet-profiler [PATH_OR_URL]``."""

from __future__ import annotations

import argparse
import json
import sys


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="parquet-profiler", description="Browse and profile huge Parquet files.")
    p.add_argument("path", nargs="?", help="local path or URL (s3://, gs://, abfs://, https://)")
    p.add_argument("--storage-options", default="", help='fsspec options as JSON, e.g. \'{"anon": true}\'')
    p.add_argument("--block-size", type=int, default=5_000, help="rows per block loaded on demand (default 5000)")
    p.add_argument("--cache-blocks", type=int, default=32, help="blocks kept in memory (default 32)")
    p.add_argument("--duckdb-memory", default="512MB",
                   help="RAM DuckDB may use for filters, sorts and exports before spilling to temp disk (default 512MB)")
    p.add_argument("--reset-layout", action="store_true", help="ignore the saved window layout")
    args = p.parse_args(argv)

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
        opts = json.loads(args.storage_options) if args.storage_options else None
        win.open_path(args.path, opts)
    return app.exec()


if __name__ == "__main__":
    raise SystemExit(main())
