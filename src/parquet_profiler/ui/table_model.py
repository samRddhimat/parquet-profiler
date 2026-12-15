"""Qt table model that pulls rows from :class:`ParquetReader` only when the view asks for them.

When a cell's block is not cached, ``data()`` returns a placeholder and queues the
block on a one-thread pool. When it arrives the affected rows are repainted, so
the GUI never blocks on I/O, even for files on S3.
"""

from __future__ import annotations

import base64
import datetime as dt
import decimal
import json

import pyarrow as pa
from PySide6.QtCore import QAbstractTableModel, QModelIndex, QObject, QRunnable, Qt, QThreadPool, Signal
from PySide6.QtGui import QBrush, QColor

from ..core.reader import BlockKey, ParquetReader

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
    def __init__(self, reader: ParquetReader, key: BlockKey, generation: int, signals: _LoaderSignals):
        super().__init__()
        self.reader, self.key, self.generation, self.signals = reader, key, generation, signals

    def run(self) -> None:
        try:
            self.reader.get_block(self.key)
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
        self.reader = reader
        self._columns = reader.columns
        self._numeric = [self._is_numeric(c) for c in self._columns]
        self._pending: set[BlockKey] = set()
        self._generation = 0
        self.row_offset = 0  # first file row shown in the view
        self._pool = QThreadPool(self)
        self._pool.setMaxThreadCount(1)  # one file handle -> serialize reads
        self._signals = _LoaderSignals()
        self._signals.loaded.connect(self._on_loaded)
        self._signals.failed.connect(self._on_failed)

    # --------------------------------------------------------------- Qt API
    def rowCount(self, parent=QModelIndex()) -> int:
        return 0 if parent.isValid() else min(self.reader.num_rows - self.row_offset, WINDOW_ROWS)

    def columnCount(self, parent=QModelIndex()) -> int:
        return 0 if parent.isValid() else len(self._columns)

    def data(self, index: QModelIndex, role=Qt.DisplayRole):
        if not index.isValid():
            return None
        if role in (Qt.DisplayRole, Qt.ToolTipRole, Qt.ForegroundRole):
            key, off = self.reader.locate(index.row() + self.row_offset)
            tbl = self.reader.cached_block(key)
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
        if role == Qt.TextAlignmentRole:
            align = Qt.AlignRight if self._numeric[index.column()] else Qt.AlignLeft
            return int(align | Qt.AlignVCenter)
        return None

    def headerData(self, section: int, orientation, role=Qt.DisplayRole):
        if orientation == Qt.Horizontal:
            if role == Qt.DisplayRole:
                return self._columns[section]
            if role == Qt.ToolTipRole:
                name = self._columns[section]
                return f"{name}: {self.reader.column_type(name)}"
        elif role == Qt.DisplayRole:
            return str(section + self.row_offset)
        return None

    # ------------------------------------------------------------ loading
    def _request(self, key: BlockKey) -> None:
        for k in (key, self.reader.next_key(key)):  # also prefetch the following block
            if k is None or k in self._pending or self.reader.cached_block(k) is not None:
                continue
            self._pending.add(k)
            self._pool.start(_BlockLoader(self.reader, k, self._generation, self._signals))

    def _on_loaded(self, generation: int, key: BlockKey) -> None:
        if generation != self._generation:
            return
        self._pending.discard(key)
        start, stop = self.reader.block_row_range(key)
        start = max(start - self.row_offset, 0)
        stop = min(stop - self.row_offset, self.rowCount())
        if start < stop and self._columns:
            self.dataChanged.emit(self.index(start, 0), self.index(stop - 1, len(self._columns) - 1))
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
        return self.reader.num_rows > WINDOW_ROWS

    def view_row(self, file_row: int) -> int:
        """Make sure ``file_row`` is inside the window (moving it if needed); return its view row."""
        if not self.row_offset <= file_row < self.row_offset + self.rowCount():
            new = max(0, min(file_row - WINDOW_ROWS // 2, self.reader.num_rows - WINDOW_ROWS))
            self.beginResetModel()
            self.row_offset = new
            self._pending.clear()
            self._generation += 1
            self.endResetModel()
        return file_row - self.row_offset

    # ------------------------------------------------------------ columns
    def set_columns(self, columns: list[str]) -> None:
        self.beginResetModel()
        self._pool.clear()
        self._pool.waitForDone()
        self.reader.set_columns(columns)
        self._columns = self.reader.columns
        self._numeric = [self._is_numeric(c) for c in self._columns]
        self._generation += 1
        self._pending.clear()
        self.endResetModel()

    @property
    def columns(self) -> list[str]:
        return list(self._columns)

    def _is_numeric(self, name: str) -> bool:
        t = self.reader.column_type(name)
        return pa.types.is_integer(t) or pa.types.is_floating(t) or pa.types.is_decimal(t)

    def shutdown(self) -> None:
        self._generation += 1
        self._pool.clear()
        self._pool.waitForDone()
