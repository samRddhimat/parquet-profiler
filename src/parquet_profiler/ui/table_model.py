"""Qt table model that pulls rows only when the view asks for them.

Rows come from a *row source*: the :class:`ParquetReader` for the plain file, or
a :class:`QueryResult` when a filter or sort is applied. Both hand out cached
blocks of rows. When a cell's block is not cached, ``data()`` returns a
placeholder and queues the block on a one-thread pool. When it arrives the
affected rows are repainted, so the GUI never blocks on I/O, even for files on S3.

Columns are colored by data type (see :mod:`type_colors`): a dot in each header
and, optionally, a faint tint on the cells.
"""

from __future__ import annotations

import base64
import datetime as dt
import decimal
import json

import pyarrow as pa
from PySide6.QtCore import QAbstractTableModel, QModelIndex, QObject, QRunnable, Qt, QThreadPool, Signal
from PySide6.QtGui import QBrush, QColor

from ..core.query import QueryResult
from ..core.reader import BlockKey, ParquetReader
from . import type_colors

# Qt views measure scroll height in int32 pixels, so ~97M rows x 22px is the hard limit.
# Bigger files are shown through a movable window of WINDOW_ROWS rows (see set_row_offset).
WINDOW_ROWS = 50_000_000
MAX_CELL_CHARS = 300
LOADING = "…"


def format_value(v) -> str:
    if v is None:
        return "null"
    if isinstance(v, float):
        return repr(v)
    if isinstance(v, (bytes, bytearray)):
        return "0x" + bytes(v[:64]).hex() + ("…" if len(v) > 64 else "")
    if isinstance(v, (dt.datetime, dt.date, dt.time)):
        return v.isoformat(sep=" ") if isinstance(v, dt.datetime) else v.isoformat()
    if isinstance(v, (list, dict, tuple)):
        s = json.dumps(v, default=_json_default, ensure_ascii=False)
    else:
        s = str(v)
    return s if len(s) <= MAX_CELL_CHARS else s[:MAX_CELL_CHARS] + "…"


def _json_default(o):
    if isinstance(o, (dt.datetime, dt.date, dt.time)):
        return o.isoformat()
    if isinstance(o, decimal.Decimal):
        return str(o)
    if isinstance(o, (bytes, bytearray)):
        return base64.b64encode(o).decode()
    return str(o)


class _LoaderSignals(QObject):
    loaded = Signal(int, object)  # generation, key
    failed = Signal(int, object, str)


class _BlockLoader(QRunnable):
    def __init__(self, rows, key: BlockKey, generation: int, signals: _LoaderSignals):
        super().__init__()
        self.rows, self.key, self.generation, self.signals = rows, key, generation, signals

    def run(self) -> None:
        try:
            self.rows.get_block(self.key)
        except Exception as exc:  # noqa: BLE001
            self.signals.failed.emit(self.generation, self.key, str(exc))
        else:
            try:
                self.signals.loaded.emit(self.generation, self.key)
            except RuntimeError:  # model already destroyed (app closing)
                pass


class ParquetTableModel(QAbstractTableModel):
    blockLoaded = Signal(object)
    loadFailed = Signal(str)

    def __init__(self, reader: ParquetReader, parent=None):
        super().__init__(parent)
        self.reader = reader  # the file: schema, types, column selection
        self.rows = reader  # where rows come from: the reader, or a QueryResult
        self._columns = reader.columns
        self._pending: set[BlockKey] = set()
        self._generation = 0
        self.row_offset = 0  # first row (of the current row source) shown in the view
        self.color_cells = True  # faint per-type tint on cells (headers always get a dot)
        self._pool = QThreadPool(self)
        self._pool.setMaxThreadCount(1)  # one file handle -> serialize reads
        self._signals = _LoaderSignals()
        self._signals.loaded.connect(self._on_loaded)
        self._signals.failed.connect(self._on_failed)
        self._update_types()

    # --------------------------------------------------------------- Qt API
    def rowCount(self, parent=QModelIndex()) -> int:
        return 0 if parent.isValid() else max(0, min(self.rows.num_rows - self.row_offset, WINDOW_ROWS))

    def columnCount(self, parent=QModelIndex()) -> int:
        return 0 if parent.isValid() else len(self._columns)

    def data(self, index: QModelIndex, role=Qt.DisplayRole):
        if not index.isValid():
            return None
        if role in (Qt.DisplayRole, Qt.ToolTipRole, Qt.ForegroundRole):
            key, off = self.rows.locate(index.row() + self.row_offset)
            tbl = self.rows.cached_block(key)
            if tbl is None:
                if role == Qt.DisplayRole:
                    self._request(key)
                    return LOADING
                return None
            value = tbl.column(index.column())[off].as_py()
            if role == Qt.ForegroundRole:
                return QBrush(QColor("#9a9a9a")) if value is None else None
            text = format_value(value)
            if role == Qt.ToolTipRole:
                return text if len(text) > 40 else None
            return text
        if role == Qt.BackgroundRole:
            if not self.color_cells:
                return None
            return QBrush(type_colors.tint(self._categories[index.column()], self._dark()))
        if role == Qt.TextAlignmentRole:
            align = Qt.AlignRight if self._numeric[index.column()] else Qt.AlignLeft
            return int(align | Qt.AlignVCenter)
        return None

    def headerData(self, section: int, orientation, role=Qt.DisplayRole):
        if orientation == Qt.Horizontal:
            if not 0 <= section < len(self._columns):
                return None
            if role == Qt.DisplayRole:
                return self._columns[section]
            if role == Qt.DecorationRole:
                return type_colors.dot_icon(self._categories[section], self._dark())
            if role == Qt.ToolTipRole:
                name = self._columns[section]
                cat = type_colors.LABELS[self._categories[section]]
                return f"{name}: {self.reader.column_type(name)}  ({cat})"
        elif role in (Qt.DisplayRole, Qt.ToolTipRole):
            pos = section + self.row_offset
            file_row = self.file_row(pos)
            if role == Qt.ToolTipRole:
                if self.is_view:
                    return f"Result row {pos:,}" + ("" if file_row is None else f", file row {file_row:,}")
                return None
            return str(pos if file_row is None else file_row)
        return None

    # ------------------------------------------------------------ views
    @property
    def is_view(self) -> bool:
        """True when a filter or sort is applied."""
        return self.rows is not self.reader

    def file_row(self, pos: int) -> int | None:
        """Row number in the file for row ``pos`` of the current view (None if not known yet)."""
        if not self.is_view:
            return pos
        try:
            return self.rows.file_row(pos)
        except IndexError:
            return None

    def set_view(self, result: QueryResult | None) -> None:
        """Show a filtered/sorted result, or the plain file again with ``None``."""
        self.beginResetModel()
        self._pool.clear()
        self._pool.waitForDone()
        old = self.rows
        self.rows = result if result is not None else self.reader
        self._columns = self.rows.columns if result is not None else self.reader.columns
        self.row_offset = 0
        self._generation += 1
        self._pending.clear()
        self._update_types()
        self.endResetModel()
        if old is not self.reader and old is not self.rows:
            old.close()

    # ------------------------------------------------------------ loading
    def _request(self, key: BlockKey) -> None:
        for k in (key, self.rows.next_key(key)):  # also prefetch the following block
            if k is None or k in self._pending or self.rows.cached_block(k) is not None:
                continue
            self._pending.add(k)
            self._pool.start(_BlockLoader(self.rows, k, self._generation, self._signals))

    def _on_loaded(self, generation: int, key: BlockKey) -> None:
        if generation != self._generation:
            return
        self._pending.discard(key)
        start, stop = self.rows.block_row_range(key)
        start = max(start - self.row_offset, 0)
        stop = min(stop - self.row_offset, self.rowCount())
        if start < stop and self._columns:
            self.dataChanged.emit(self.index(start, 0), self.index(stop - 1, len(self._columns) - 1))
            if self.is_view:
                self.headerDataChanged.emit(Qt.Vertical, start, stop - 1)
        self.blockLoaded.emit(key)

    def _on_failed(self, generation: int, key: BlockKey, msg: str) -> None:
        if generation == self._generation:
            self._pending.discard(key)
            self.loadFailed.emit(msg)

    def wait_idle(self, msecs: int = -1) -> bool:
        """Block until queued loads finish (used by tests / headless checks)."""
        return self._pool.waitForDone(msecs)

    # ------------------------------------------------------------- window
    @property
    def is_windowed(self) -> bool:
        return self.rows.num_rows > WINDOW_ROWS

    def view_row(self, row: int) -> int:
        """Make sure ``row`` is inside the window (moving it if needed); return its view row."""
        if not self.row_offset <= row < self.row_offset + self.rowCount():
            new = max(0, min(row - WINDOW_ROWS // 2, self.rows.num_rows - WINDOW_ROWS))
            self.beginResetModel()
            self.row_offset = new
            self._pending.clear()
            self._generation += 1
            self.endResetModel()
        return row - self.row_offset

    # ------------------------------------------------------------ columns
    def set_columns(self, columns: list[str]) -> None:
        """Change the shown columns. Drops any filter/sort view (the caller re-applies it)."""
        self.beginResetModel()
        self._pool.clear()
        self._pool.waitForDone()
        old = self.rows
        self.reader.set_columns(columns)
        self.rows = self.reader
        self._columns = self.reader.columns
        self.row_offset = 0
        self._update_types()
        self._generation += 1
        self._pending.clear()
        self.endResetModel()
        if old is not self.reader:
            old.close()

    @property
    def columns(self) -> list[str]:
        return list(self._columns)

    def category(self, column: int) -> str:
        return self._categories[column]

    def set_color_cells(self, on: bool) -> None:
        self.color_cells = on
        if self.rowCount() and self.columnCount():
            self.dataChanged.emit(self.index(0, 0), self.index(self.rowCount() - 1, self.columnCount() - 1), [Qt.BackgroundRole])

    def refresh_theme(self) -> None:
        """Call after the light/dark theme changes so headers and cells pick the new colors."""
        self._dark_cache = None
        if self.columnCount():
            self.headerDataChanged.emit(Qt.Horizontal, 0, self.columnCount() - 1)
        self.set_color_cells(self.color_cells)

    def _dark(self) -> bool:
        if getattr(self, "_dark_cache", None) is None:
            self._dark_cache = type_colors.is_dark()
        return self._dark_cache

    def _update_types(self) -> None:
        types = [self.reader.column_type(c) for c in self._columns]
        self._categories = [type_colors.type_category(t) for t in types]
        self._numeric = [
            pa.types.is_integer(t) or pa.types.is_floating(t) or pa.types.is_decimal(t) for t in types
        ]

    def shutdown(self) -> None:
        self._generation += 1
        self._pool.clear()
        self._pool.waitForDone()
        if self.is_view:
            self.rows.close()
            self.rows = self.reader
