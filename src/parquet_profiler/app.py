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
    p.add_argument("--ls", action="store_true",
                   help="list the folder at PATH (or, with only --connection, its buckets), marking Parquet files "
                        "and Delta Lake / Iceberg tables, and exit")
    p.add_argument("--all", action="store_true", help="with --ls: also list names starting with _ or .")
    p.add_argument("--compare", nargs=2, metavar=("A", "B"),
                   help="print the schema differences of two files or folders and exit (no window)")
    p.add_argument("--only-diffs", action="store_true", help="with --compare: hide fields that match")
    p.add_argument("--drift", metavar="FOLDER_OR_GLOB",
                   help="print which file changed the schema of a folder, and whether it is safe, then exit")
    p.add_argument("--order", choices=["path", "mtime"], default="path",
                   help="with --drift: order files by path (default) or by modified time")
    p.add_argument("--only-breaking", action="store_true", help="with --drift: list only breaking changes")
    p.add_argument("--as-of", default=None, metavar="VERSION_OR_TIME",
                   help="Delta Lake / Iceberg: open this version, snapshot id or time (e.g. 2026-12-01T09:00)")
    p.add_argument("--history", action="store_true",
                   help="print the versions of the Delta Lake / Iceberg table at PATH and exit")
    p.add_argument("--rules", metavar="RULES_FILE",
                   help="run the quality rules in this file on PATH, print pass/fail per file and exit "
                        "(exit code 1 when an error-level rule fails)")
    p.add_argument("--partitions", action="store_true",
                   help="print rows, size and files per partition of PATH (flags small/oversized files) and exit")
    p.add_argument("--small-mb", type=float, default=32, help="with --partitions: small-file limit (default 32)")
    p.add_argument("--large-mb", type=float, default=1024, help="with --partitions: oversized-file limit (default 1024)")
    p.add_argument("--only-problems", action="store_true",
                   help="with --rules, --partitions or --pii: list only failing rules / flagged partitions / "
                        "medium and high PII findings")
    p.add_argument("--advise", action="store_true",
                   help="print write-side advice for PATH (row groups, compression, sort order, partitions, "
                        "encodings) with code to apply it, then exit")
    p.add_argument("--tool", choices=["pyarrow", "duckdb", "spark"], default=None,
                   help="with --advise: show code for this tool only (default: all three)")
    p.add_argument("--diff", nargs=2, metavar=("A", "B"),
                   help="compare the rows of two files, folders or tables on --key and print added, removed and "
                        "changed rows, then exit (exit code 1 when they differ)")
    p.add_argument("--key", default="", help="with --diff: key column(s), comma-separated (e.g. id or order_id,line)")
    p.add_argument("--ignore", default="", help="with --diff: columns not to compare, comma-separated")
    p.add_argument("--tolerance", type=float, default=0.0, help="with --diff: numbers this close count as equal")
    p.add_argument("--as-of-a", default=None, help="with --diff: table version or time for A")
    p.add_argument("--as-of-b", default=None, help="with --diff: table version or time for B")
    p.add_argument("--connection-b", default=None, help="with --diff: saved connection for B (default: --connection)")
    p.add_argument("--limit", type=int, default=20, help="with --diff: rows of each kind to print (default 20)")
    p.add_argument("--export", default=None, metavar="FILE",
                   help="with --diff: save every difference to FILE (.parquet or .csv)")
    p.add_argument("--pii", action="store_true",
                   help="scan PATH for personal data (emails, phones, Aadhaar, PAN, cards…) and exit "
                        "(exit code 1 when something is found with medium or high confidence)")
    p.add_argument("--sample-rows", type=int, default=10_000, help="with --pii: rows to check (default 10000)")
    p.add_argument("--block-size", type=int, default=5_000, help="rows per block loaded on demand (default 5000)")
    p.add_argument("--cache-blocks", type=int, default=32, help="blocks kept in memory (default 32)")
    p.add_argument("--duckdb-memory", default="512MB",
                   help="RAM DuckDB may use for filters, sorts and exports before spilling to temp disk (default 512MB)")
    p.add_argument("--reset-layout", action="store_true", help="ignore the saved window layout")
    args = p.parse_args(argv)
    opts = json.loads(args.storage_options) if args.storage_options else None

    if (args.list_connections or args.compare or args.drift or args.rules or args.partitions or args.history
            or args.advise or args.diff or args.pii or args.ls):
        if args.ls and not args.path and not args.connection:
            p.error("--ls needs a folder URL (e.g. s3://bucket/) or a --connection")
        if (args.rules or args.partitions or args.history or args.advise or args.pii) and not args.path:
            p.error("give the file, folder or table to check")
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
        win.open_path(args.path, opts, connection=args.connection, as_of=args.as_of)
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
        if args.ls:
            from .core import browse
            from .core.connections import PROTOCOLS

            proto, path = browse.split_url(args.path or "")
            if not args.path:
                proto = PROTOCOLS[store.get(args.connection).kind][0]
            listing = browse.list_folder(browse.filesystem(proto, full), browse.start_folder(path), proto)
            found = browse.probe_tables(browse.filesystem(proto, full), listing)
            for e in listing.entries:
                e.kind = found.get(e.path, e.kind)
            print(browse.format_listing(listing, args.all))
            return 0
        if args.rules:
            from .core.rules import format_text as rules_text, run_rules

            with open(args.rules, encoding="utf-8") as f:
                report = run_rules(args.path, f.read(), full, args.as_of, args.duckdb_memory)
            print(rules_text(report, args.only_problems))
            return 0 if report.ok else 1
        if args.diff:
            from .core.data_diff import format_text as diff_text, run_diff

            a, b = args.diff
            opts_b = full
            if args.connection_b:
                opts_b = merge_options(store.storage_options(args.connection_b), opts or {})
            keys = [k.strip() for k in args.key.split(",") if k.strip()]
            ignore = [k.strip() for k in args.ignore.split(",") if k.strip()]
            d = run_diff(a, b, keys, full, opts_b, args.as_of_a, args.as_of_b, ignore=ignore,
                         limit=max(0, args.limit), tolerance=args.tolerance, memory_limit=args.duckdb_memory)
            try:
                print(diff_text(d, max(0, args.limit)))
                if args.export and not d.same:
                    print(f"\nSaved every difference to {d.export(args.export)}")
            finally:
                d.close()
            return 0 if d.same else 1
        if args.pii:
            from .core.pii import format_text as pii_text, run_scan

            report = run_scan(args.path, full, args.as_of, args.sample_rows)
            print(pii_text(report, args.only_problems))
            return 1 if report.flagged else 0
        if args.advise:
            from .core.advice import TOOLS, format_text as advice_text, run_advice
            from .core.reader import ParquetReader
            from .core.source import resolve

            tool = {t.lower(): t for t in TOOLS}.get(args.tool) if args.tool else None
            with ParquetReader(resolve(args.path, full, as_of=args.as_of), cache_blocks=1) as reader:
                print(advice_text(run_advice(reader, args.duckdb_memory), tool))
            return 0
        if args.partitions or args.history:
            from .core import partitions
            from .core.reader import ParquetReader
            from .core.source import resolve

            with ParquetReader(resolve(args.path, full, as_of=args.as_of), cache_blocks=1) as reader:
                if args.history:
                    t = reader.source.table
                    if t is None:
                        raise ValueError(f"{args.path} is not a Delta Lake or Iceberg table")
                    print(f"{args.path}: showing {t.label}" + (f"; {t.delete_note}" if t.delete_note else ""))
                    for s in t.history:
                        when = s.timestamp.astimezone().strftime("%Y-%m-%d %H:%M:%S") if s.timestamp else "-"
                        mark = "*" if s.id == t.snapshot.id else " "
                        print(f"{mark} {s.id:>20}  {when}  {s.operation:12} {s.summary}")
                else:
                    rep = partitions.analyze(reader, args.small_mb, args.large_mb)
                    print(partitions.format_text(rep, args.only_problems))
            return 0
        if args.drift:
            from .core.drift import format_text as drift_text, scan

            report = scan(args.drift, full, args.order, as_of=args.as_of)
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
