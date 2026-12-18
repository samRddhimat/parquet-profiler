"""Lazy, block-based Parquet reader.

Only the footer is read when a file is opened. Rows are fetched in fixed-size
*blocks* (default 5,000 rows) that never cross a row-group boundary, so a block
is addressed as ``(row_group, block_index)``. Blocks come from a generator built
on ``ParquetFile.iter_batches`` and are kept in a small LRU cache, which keeps
memory flat no matter how big the file is.

Scrolling forward through a row group reuses the live generator, so each block
is decoded once. Jumping elsewhere starts a new generator for that row group.
"""

from __future__ import annotations

import bisect
import threading
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from typing import Iterator

import pyarrow as pa
import pyarrow.parquet as pq

from .deletes import count_between, drop_deleted
from .source import Source

BlockKey = tuple[int, int]  # (row_group, block_index_within_row_group)


class SchemaMismatchError(ValueError):
    """The files of a folder have column types that cannot be read as one table."""


class Part:
    """One Parquet file of a source: its path, footer and hive partition values."""

    def __init__(self, path: str, metadata: pq.FileMetaData):
        self.path = path
        self.metadata = metadata
        self.arrow_schema = metadata.schema.to_arrow_schema()
        self.columns = set(self.arrow_schema.names)
        self.partition_values: dict[str, str | None] = {}
        self.deleted = None  # sorted deleted row positions (table deletion vectors / delete files)
        self._typed: dict[str, object] = {}

    @property
    def live_rows(self) -> int:
        return self.metadata.num_rows - (len(self.deleted) if self.deleted else 0)

    def partition_array(self, name: str, typ: pa.DataType, n: int) -> pa.Array:
        """``n`` copies of this file's value for partition column ``name`` (text converted to ``typ``)."""
        if name not in self._typed:
            v = self.partition_values.get(name)
            scalar = None
            if v is not None:
                try:
                    scalar = pa.array([str(v)], pa.string()).cast(typ)[0].as_py()
                except (pa.ArrowInvalid, pa.ArrowNotImplementedError):
                    scalar = None  # same as DuckDB's TRY_CAST
            self._typed[name] = scalar
        v = self._typed[name]
        return pa.nulls(n, typ) if v is None else pa.array([v] * n, typ)


_DUCK_TYPES = {
    "BIGINT": pa.int64(), "INTEGER": pa.int32(), "SMALLINT": pa.int16(), "TINYINT": pa.int8(),
    "DOUBLE": pa.float64(), "FLOAT": pa.float32(), "BOOLEAN": pa.bool_(), "DATE": pa.date32(),
    "TIMESTAMP": pa.timestamp("us"), "TIMESTAMPTZ": pa.timestamp("us", tz="UTC"), "BLOB": pa.binary(),
    "VARCHAR": pa.string(),
}


def duckdb_to_arrow(t: str) -> pa.DataType:
    """Arrow type for a partition column's DuckDB type name."""
    t = t.upper().strip()
    if t.startswith("DECIMAL"):
        import re

        m = re.match(r"DECIMAL\((\d+),\s*(\d+)\)", t)
        if m:
            return pa.decimal128(int(m.group(1)), int(m.group(2)))
    return _DUCK_TYPES.get(t, pa.string())


def _read_footers(source: Source, paths: list[str], threads: int) -> list[pq.FileMetaData]:
    def one(path):
        with source.open_file(path) as fh:
            try:
                return pq.ParquetFile(fh).metadata
            except Exception as exc:  # noqa: BLE001
                raise ValueError(f"{path}: {exc}") from exc

    if len(paths) == 1:
        return [one(paths[0])]
    with ThreadPoolExecutor(max_workers=max(1, min(threads, len(paths)))) as ex:
        return list(ex.map(one, paths))


def _plain_type(t: pa.DataType) -> pa.DataType:
    """string_view / binary_view (written by some tools, e.g. delta-rs) as plain string / binary."""
    if t == pa.string_view():
        return pa.string()
    if t == pa.binary_view():
        return pa.binary()
    if pa.types.is_list(t) or pa.types.is_large_list(t):
        maker = pa.list_ if pa.types.is_list(t) else pa.large_list
        return maker(t.value_field.with_type(_plain_type(t.value_type)))
    if pa.types.is_struct(t):
        return pa.struct([f.with_type(_plain_type(f.type)) for f in t])
    return t


def _plain(schema: pa.Schema) -> pa.Schema:
    return pa.schema([f.with_type(_plain_type(f.type)) for f in schema], metadata=schema.metadata)


def _unify(schemas: list[pa.Schema], paths: list[str]) -> pa.Schema:
    """One schema for all files: columns by name, compatible types widened (int32 + int64 -> int64)."""
    if len(schemas) > 1:
        schemas = [_plain(s) for s in schemas]
    first = schemas[0].remove_metadata()
    if all(s.remove_metadata().equals(first) for s in schemas[1:]):
        return schemas[0]
    try:
        return pa.unify_schemas([s.remove_metadata() for s in schemas], promote_options="permissive")
    except (pa.ArrowInvalid, pa.ArrowTypeError) as exc:
        raise ValueError(
            f"The {len(paths):,} files have schemas that cannot be combined ({exc}). "
            "Use Data > Schema drift report to see which file changed what."
        ) from exc


class _MissingChunk:
    """Stands in for a column chunk a file does not have (column added later)."""

    statistics = None
    num_values = 0
    total_compressed_size = 0
    total_uncompressed_size = 0
    compression = "n/a"
    encodings = ()


class _RowGroupView:
    def __init__(self, rg, index_map: list[int | None]):
        self._rg = rg
        self._map = index_map
        self.num_rows = rg.num_rows
        self.total_byte_size = rg.total_byte_size
        self.num_columns = len(index_map)

    def column(self, i: int):
        j = self._map[i]
        return _MissingChunk() if j is None else self._rg.column(j)


class DatasetMetadata:
    """Footers of many files seen as one: row groups of every file, in file order.

    Looks enough like :class:`pyarrow.parquet.FileMetaData` for the stats,
    row-group and profile code. Leaf columns follow the first file; a file
    that lacks one shows it as a chunk without statistics.
    """

    def __init__(self, parts: list[Part]):
        self.parts = parts
        first = parts[0].metadata
        self.schema = first.schema
        self.num_columns = first.num_columns
        self.num_files = len(parts)
        self.num_rows = sum(p.metadata.num_rows for p in parts)
        self.num_row_groups = sum(p.metadata.num_row_groups for p in parts)
        self.serialized_size = sum(p.metadata.serialized_size for p in parts)
        self.format_version = first.format_version
        self.created_by = first.created_by
        names = [self.schema.column(i).path for i in range(self.num_columns)]
        self._maps = []
        for p in parts:
            md = p.metadata
            own = {md.schema.column(i).path: i for i in range(md.num_columns)}
            self._maps.append([own.get(n) for n in names])
        self._index = [(pi, li) for pi, p in enumerate(parts) for li in range(p.metadata.num_row_groups)]

    def row_group(self, i: int) -> _RowGroupView:
        pi, li = self._index[i]
        return _RowGroupView(self.parts[pi].metadata.row_group(li), self._maps[pi])


class ParquetReader:
    def __init__(self, source: Source, block_size: int = 5_000, cache_blocks: int = 32,
                 open_files: int = 8, footer_threads: int = 16):
        if block_size <= 0:
            raise ValueError("block_size must be positive")
        self.source = source
        self.block_size = block_size
        self.cache_blocks = max(1, cache_blocks)
        self._open_limit = max(1, open_files)
        self._files: OrderedDict[int, tuple] = OrderedDict()  # part -> (handle, ParquetFile), LRU

        paths = source.paths
        if source.is_dataset:
            metas = _read_footers(source, paths, footer_threads)
        else:
            fh = source.open()
            pf = pq.ParquetFile(fh)  # reads the footer only
            metas = [pf.metadata]
            self._files[0] = (fh, pf)
        self.parts = [Part(p, m) for p, m in zip(paths, metas)]
        try:
            self.file_schema = _unify([m.schema.to_arrow_schema() for m in metas], paths)
        except ValueError as exc:
            raise SchemaMismatchError(str(exc)) from exc
        # partition columns that clash with a real column are left to the file
        if source.partitions and set(source.partitions) & set(self.file_schema.names):
            source.partitions = {}
        self.partition_types = {k: duckdb_to_arrow(t) for k, t in source.partitions.items()}
        for part in self.parts:
            part.partition_values = source.partition_values(part.path)
            part.deleted = source.deleted_positions(part.path)
        self.schema = self.file_schema
        for k, t in self.partition_types.items():
            self.schema = self.schema.append(pa.field(k, t))
        self.metadata = metas[0] if len(metas) == 1 and not source.is_dataset else DatasetMetadata(self.parts)
        self.all_columns: list[str] = list(self.schema.names)
        self._columns: list[str] = list(self.all_columns)

        # global row groups, in file order: (part index, row group inside the part).
        # Row counts are of live rows: deleted rows of a table are left out everywhere.
        self.rg_map: list[tuple[int, int]] = []
        self.rg_file_start: list[int] = []  # first row of each row group inside its file (deleted rows counted)
        rg_rows = []
        offsets, total = [], 0
        for pi, part in enumerate(self.parts):
            offsets.append(total)
            start = 0
            for li in range(part.metadata.num_row_groups):
                n = part.metadata.row_group(li).num_rows
                self.rg_map.append((pi, li))
                self.rg_file_start.append(start)
                rg_rows.append(n - count_between(part.deleted, start, start + n))
                start += n
            total += part.live_rows
        source.file_offsets = offsets
        self.deleted_rows = sum(len(p.deleted) for p in self.parts if p.deleted)
        self.row_group_rows = rg_rows
        self.row_group_offsets = [0]
        for n in rg_rows:
            self.row_group_offsets.append(self.row_group_offsets[-1] + n)
        self.num_rows = self.row_group_offsets[-1]

        self._cache: OrderedDict[BlockKey, pa.Table] = OrderedDict()
        self._cursor: tuple[int, int, Iterator[pa.Table]] | None = None  # (rg, next_block, gen)
        self._lock = threading.RLock()  # guards the cache dict (held only briefly)
        self._io_lock = threading.RLock()  # guards the file handles and live generator
        self.blocks_read = 0  # number of blocks decoded (cache misses), handy for tests

    @property
    def num_files(self) -> int:
        return len(self.parts)

    @property
    def schema_versions(self) -> int:
        """How many different schemas the files have (1 = they all match)."""
        seen = []
        for p in self.parts:
            sch = p.arrow_schema.remove_metadata()
            if not any(sch.equals(o) for o in seen):
                seen.append(sch)
        return len(seen)

    @property
    def parquet_file(self) -> pq.ParquetFile:
        """The first file (kept for callers that want the raw Parquet schema)."""
        return self._part_file(0)

    @property
    def raw_schema_text(self) -> str:
        text = str(self.parts[0].metadata.schema)
        if self.source.is_dataset:
            text = f"# Parquet schema of the first of {self.num_files:,} files: {self.parts[0].path}\n" + text
            if self.partition_types:
                text += "\n# Hive partition columns (from folder names): " + ", ".join(
                    f"{k} {t}" for k, t in self.partition_types.items())
        return text

    def _part_file(self, pi: int) -> pq.ParquetFile:
        with self._io_lock:
            hit = self._files.get(pi)
            if hit is not None:
                self._files.move_to_end(pi)
                return hit[1]
            fh = self.source.open_file(self.parts[pi].path)
            pf = pq.ParquetFile(fh, metadata=self.parts[pi].metadata)
            self._files[pi] = (fh, pf)
            while len(self._files) > self._open_limit:
                _, (old, _pf) = self._files.popitem(last=False)
                try:
                    old.close()
                except Exception:  # noqa: BLE001
                    pass
            return pf

    # ------------------------------------------------------------------ columns
    @property
    def columns(self) -> list[str]:
        return list(self._columns)

    def set_columns(self, columns: list[str]) -> None:
        """Choose which top-level columns are read. Unselected columns are never decoded."""
        unknown = [c for c in columns if c not in self.all_columns]
        if unknown:
            raise KeyError(f"Unknown columns: {unknown}")
        if not columns:
            raise ValueError("Select at least one column")
        with self._io_lock, self._lock:
            # keep file order so the table matches the schema
            self._columns = [c for c in self.all_columns if c in set(columns)]
            self._cache.clear()
            self._cursor = None

    def column_type(self, name: str) -> pa.DataType:
        return self.schema.field(name).type

    # ---------------------------------------------------------------- addressing
    def locate(self, row: int) -> tuple[BlockKey, int]:
        """Map a global row number to ``(block_key, offset_inside_block)``."""
        if not 0 <= row < self.num_rows:
            raise IndexError(row)
        rg = bisect.bisect_right(self.row_group_offsets, row) - 1
        in_rg = row - self.row_group_offsets[rg]
        return (rg, in_rg // self.block_size), in_rg % self.block_size

    def block_row_range(self, key: BlockKey) -> tuple[int, int]:
        """Global ``[start, stop)`` rows covered by a block."""
        rg, idx = key
        start = self.row_group_offsets[rg] + idx * self.block_size
        stop = min(start + self.block_size, self.row_group_offsets[rg + 1])
        return start, stop

    def next_key(self, key: BlockKey) -> BlockKey | None:
        rg, idx = key
        if (idx + 1) * self.block_size < self.row_group_rows[rg]:
            return rg, idx + 1
        rg += 1
        while rg < len(self.row_group_rows) and self.row_group_rows[rg] == 0:
            rg += 1
        return (rg, 0) if rg < len(self.row_group_rows) else None

    # ------------------------------------------------------------------- blocks
    def _iter_row_group(self, rg: int, pf: pq.ParquetFile | None = None) -> Iterator[pa.Table]:
        """Yield the row group as tables of exactly ``block_size`` rows (last may be short)."""
        pi, local = self.rg_map[rg]
        pf = pf or self._part_file(pi)
        part = self.parts[pi]
        in_file = [c for c in self._columns if c in part.columns]
        pending: pa.Table | None = None
        file_row = self.rg_file_start[rg]
        for batch in pf.iter_batches(
            batch_size=self.block_size, row_groups=[local], columns=in_file, use_threads=False
        ):
            first, file_row = file_row, file_row + batch.num_rows
            if part.deleted:
                batch = drop_deleted(batch, part.deleted, first)
            tbl = self._conform(pa.Table.from_batches([batch]), part)
            pending = tbl if pending is None else pa.concat_tables([pending, tbl])
            while pending.num_rows >= self.block_size:
                yield pending.slice(0, self.block_size).combine_chunks()
                pending = pending.slice(self.block_size)
        if pending is not None and pending.num_rows:
            yield pending.combine_chunks()

    def _conform(self, tbl: pa.Table, part: "Part") -> pa.Table:
        """Bring a batch of one file to the dataset's shape: same columns, order and types."""
        if not self.source.is_dataset:
            return tbl
        n = tbl.num_rows
        arrays, fields = [], []
        for name in self._columns:
            f = self.schema.field(name)
            if name in self.partition_types:
                arr = part.partition_array(name, f.type, n)
            elif name in tbl.column_names:
                arr = tbl.column(name)
                if arr.type != f.type:
                    arr = arr.cast(f.type)
            else:
                arr = pa.nulls(n, f.type)  # column missing from this file
            arrays.append(arr)
            fields.append(f)
        return pa.Table.from_arrays(arrays, schema=pa.schema(fields))

    def cached_block(self, key: BlockKey) -> pa.Table | None:
        with self._lock:
            tbl = self._cache.get(key)
            if tbl is not None:
                self._cache.move_to_end(key)
            return tbl

    def get_block(self, key: BlockKey) -> pa.Table:
        """Return a block, decoding it if needed. Thread-safe.

        The cache lock is not held while decoding, so the GUI thread can keep
        reading cached blocks while a worker thread fetches a new one.
        """
        tbl = self.cached_block(key)
        if tbl is not None:
            return tbl
        with self._io_lock:
            tbl = self.cached_block(key)  # another thread may have loaded it meanwhile
            if tbl is not None:
                return tbl
            rg, idx = key
            if self._cursor and self._cursor[0] == rg and self._cursor[1] <= idx:
                _, next_idx, gen = self._cursor
            else:
                next_idx, gen = 0, self._iter_row_group(rg)
            # advance (caching what we pass, so stepping back a little is free)
            while True:
                tbl = next(gen)
                self.blocks_read += 1
                self._put((rg, next_idx), tbl)
                if next_idx == idx:
                    break
                next_idx += 1
            self._cursor = (rg, idx + 1, gen)
            return tbl

    def _put(self, key: BlockKey, tbl: pa.Table) -> None:
        with self._lock:
            self._cache[key] = tbl
            self._cache.move_to_end(key)
            while len(self._cache) > self.cache_blocks:
                self._cache.popitem(last=False)

    def iter_blocks(self, start_row: int = 0) -> Iterator[tuple[int, pa.Table]]:
        """Stream ``(first_row, table)`` from ``start_row`` to the end, bypassing the cache.

        Uses its own file handle, so it is safe to run alongside the table view
        (e.g. for an export running in the background).
        """
        fh = pf = None
        open_part = None
        try:
            for rg in range(len(self.row_group_rows)):
                if self.row_group_offsets[rg + 1] <= start_row:
                    continue
                pi = self.rg_map[rg][0]
                if pi != open_part:
                    if fh is not None:
                        fh.close()
                    fh = self.source.open_file(self.parts[pi].path)
                    pf = pq.ParquetFile(fh, metadata=self.parts[pi].metadata)
                    open_part = pi
                row = self.row_group_offsets[rg]
                for tbl in self._iter_row_group(rg, pf):
                    if row + tbl.num_rows > start_row:
                        yield row, tbl
                    row += tbl.num_rows
        finally:
            if fh is not None:
                fh.close()

    # -------------------------------------------------------------------- cells
    def cell(self, row: int, column: int):
        """Python value at (row, column index within the *selected* columns). Loads if needed."""
        key, off = self.locate(row)
        return self.get_block(key).column(column)[off].as_py()

    # -------------------------------------------------------------------- misc
    @property
    def cache_info(self) -> tuple[int, int]:
        """(blocks cached, approximate bytes held)."""
        with self._lock:
            return len(self._cache), sum(t.nbytes for t in self._cache.values())

    def close(self) -> None:
        with self._io_lock, self._lock:
            self._cache.clear()
            self._cursor = None
            while self._files:
                _, (fh, _pf) = self._files.popitem()
                try:
                    fh.close()
                except Exception:  # noqa: BLE001
                    pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
