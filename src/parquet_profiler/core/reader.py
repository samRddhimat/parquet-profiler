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
from typing import Iterator

import pyarrow as pa
import pyarrow.parquet as pq

from .source import Source

BlockKey = tuple[int, int]  # (row_group, block_index_within_row_group)


class ParquetReader:
    def __init__(self, source: Source, block_size: int = 5_000, cache_blocks: int = 32):
        if block_size <= 0:
            raise ValueError("block_size must be positive")
        self.source = source
        self.block_size = block_size
        self.cache_blocks = max(1, cache_blocks)

        self._fh = source.open()
        self.parquet_file = pq.ParquetFile(self._fh)  # reads the footer only
        self.metadata = self.parquet_file.metadata
        self.schema = self.parquet_file.schema_arrow
        self.all_columns: list[str] = list(self.schema.names)
        self._columns: list[str] = list(self.all_columns)

        rg_rows = [self.metadata.row_group(i).num_rows for i in range(self.metadata.num_row_groups)]
        self.row_group_rows = rg_rows
        self.row_group_offsets = [0]
        for n in rg_rows:
            self.row_group_offsets.append(self.row_group_offsets[-1] + n)
        self.num_rows = self.row_group_offsets[-1]

        self._cache: OrderedDict[BlockKey, pa.Table] = OrderedDict()
        self._cursor: tuple[int, int, Iterator[pa.Table]] | None = None  # (rg, next_block, gen)
        self._lock = threading.RLock()  # guards the cache dict (held only briefly)
        self._io_lock = threading.RLock()  # guards the file handle and live generator
        self.blocks_read = 0  # number of blocks decoded (cache misses), handy for tests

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
        pf = pf or self.parquet_file
        pending: pa.Table | None = None
        for batch in pf.iter_batches(
            batch_size=self.block_size, row_groups=[rg], columns=self._columns, use_threads=False
        ):
            tbl = pa.Table.from_batches([batch])
            pending = tbl if pending is None else pa.concat_tables([pending, tbl])
            while pending.num_rows >= self.block_size:
                yield pending.slice(0, self.block_size).combine_chunks()
                pending = pending.slice(self.block_size)
        if pending is not None and pending.num_rows:
            yield pending.combine_chunks()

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
        with self.source.open() as fh:
            pf = pq.ParquetFile(fh)
            for rg in range(len(self.row_group_rows)):
                if self.row_group_offsets[rg + 1] <= start_row:
                    continue
                row = self.row_group_offsets[rg]
                for tbl in self._iter_row_group(rg, pf):
                    if row + tbl.num_rows > start_row:
                        yield row, tbl
                    row += tbl.num_rows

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
            try:
                self._fh.close()
            except Exception:  # noqa: BLE001
                pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
