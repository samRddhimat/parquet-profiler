"""Row-group view: size, row count and per-group stats of one column.

Everything in the first columns comes from the footer and shows instantly.
**Scan groups** reads the chosen column once with DuckDB (in the background,
cancellable) and adds exact per-group counts, min/max and distinct values. When
a filter is active and *Only filtered rows* is ticked, the scan also shows how
many rows of each group match it, which tells you how well the filter prunes.

Double-click a row group to jump to its first row in the table.
"""

from __future__ import annotations

import pyarrow as pa
from PySide6.QtCore import QRect, Qt, QThreadPool, QTimer, Signal
from PySide6.QtGui import QColor, QPainter
from PySide6.QtWidgets import (
    QApplication,
    QCheckBox,
    QComboBox,
    QHBoxLayout,
    QLabel,
    QProgressBar,
    QPushButton,
    QStyledItemDelegate,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
    QWidget,
)

from ..core.profile import ColumnProfiler
from ..core.reader import ParquetReader
from ..core.rowgroups import chunk_stats, leaf_paths, row_group_infos, scan_expression
from ..core.stats import human_bytes
from . import type_colors
from .table_model import format_value
from .workers import Task

BASE_HEADERS = ["Row group", "First row", "Rows", "Size", "Ratio", "Nulls", "Min", "Max", "Column size", "Encodings"]
HEADER_TIPS = {
    "Size": "Compressed size of the whole row group",
    "Ratio": "Uncompressed / compressed size of the row group",
    "Nulls": "Null count of the chosen column in this group (footer statistics, whole file)",
    "Min": "Smallest value of the chosen column in this group (footer statistics)",
    "Max": "Largest value of the chosen column in this group (footer statistics)",
    "Column size": "Compressed size of the chosen column in this group",
    "Matching rows": "Rows of this group that match the filter (from the scan)",
}
SCAN_HEADERS = ["Scanned rows", "Scanned nulls", "Scanned min", "Scanned max", "Distinct (approx.)"]
MAX_GROUPS = 100_000  # more than this is shown truncated, to stay responsive
BAR_ROLE = Qt.UserRole + 1  # 0..1 share for the inline size bar
SORT_ROLE = Qt.UserRole + 2


class _NumItem(QTableWidgetItem):
    """Sorts by a number stored under SORT_ROLE instead of by text."""

    def __lt__(self, other):  # noqa: D105
        a, b = self.data(SORT_ROLE), other.data(SORT_ROLE)
        if a is None or b is None:
            return super().__lt__(other)
        try:
            return a < b
        except TypeError:
            return str(a) < str(b)


def _item(text: str, sort=None, bar: float | None = None, align_right: bool = False) -> QTableWidgetItem:
    it = _NumItem(text)
    if sort is not None:
        it.setData(SORT_ROLE, sort)
    if bar is not None:
        it.setData(BAR_ROLE, bar)
    if align_right:
        it.setTextAlignment(Qt.AlignRight | Qt.AlignVCenter)
    return it


class _BarDelegate(QStyledItemDelegate):
    """Shades the cell from the left, as far as its share of the biggest value (a quiet in-cell bar)."""

    def paint(self, painter: QPainter, option, index) -> None:
        share = index.data(BAR_ROLE)
        if share:
            painter.save()
            dark = type_colors.is_dark(option.palette)
            c = QColor("#8a8a8a")
            c.setAlpha(70 if dark else 45)
            r = option.rect.adjusted(1, 3, -1, -3)
            painter.fillRect(QRect(r.left(), r.top(), max(1, int(r.width() * float(share))), r.height()), c)
            painter.restore()
        super().paint(painter, option, index)


class RowGroupPanel(QWidget):
    gotoRow = Signal(int)  # file row number
    status = Signal(str)

    def __init__(self, parent=None, memory_limit: str = "512MB"):
        super().__init__(parent)
        self.reader: ParquetReader | None = None
        self.memory_limit = memory_limit
        self._profiler: ColumnProfiler | None = None
        self._running = False
        self._task: Task | None = None
        self.where = ""
        self.last_scan: list[dict] | None = None

        self.combo = QComboBox()
        self.combo.setMinimumContentsLength(16)
        self.combo.setToolTip("Column whose per-group statistics are shown")
        self.combo.currentIndexChanged.connect(self._fill_column)
        self.use_filter = QCheckBox("Only filtered rows")
        self.use_filter.setChecked(True)
        self.use_filter.setEnabled(False)
        self.btn_scan = QPushButton("Scan groups")
        self.btn_scan.setToolTip("Read this column once and compute exact per-group stats (background, cancellable)")
        self.btn_cancel = QPushButton("Cancel")
        self.btn_cancel.setEnabled(False)
        self.btn_scan.clicked.connect(self.scan)
        self.btn_cancel.clicked.connect(self.cancel)
        self.info = QLabel()
        self.info.setWordWrap(True)
        self.progress = QProgressBar()
        self.progress.setMaximumHeight(12)
        self.progress.setTextVisible(False)
        self.progress.hide()
        self._timer = QTimer(self, interval=250, timeout=self._poll)

        self.table = QTableWidget(0, len(BASE_HEADERS))
        self.table.setHorizontalHeaderLabels(BASE_HEADERS)
        self.table.verticalHeader().hide()
        self.table.setEditTriggers(QTableWidget.NoEditTriggers)
        self.table.setSelectionBehavior(QTableWidget.SelectRows)
        self.table.setAlternatingRowColors(True)
        self.table.setWordWrap(False)
        self.table.verticalHeader().setDefaultSectionSize(22)
        self.table.horizontalHeader().setStretchLastSection(True)
        self.table.setItemDelegate(_BarDelegate(self.table))
        self.table.cellDoubleClicked.connect(self._double_clicked)

        ctl = QHBoxLayout()
        ctl.addWidget(QLabel("Column:"))
        ctl.addWidget(self.combo, 1)
        ctl.addWidget(self.use_filter)
        ctl.addWidget(self.btn_scan)
        ctl.addWidget(self.btn_cancel)
        lay = QVBoxLayout(self)
        lay.setContentsMargins(4, 4, 4, 4)
        lay.addLayout(ctl)
        lay.addWidget(self.info)
        lay.addWidget(self.progress)
        lay.addWidget(self.table, 1)

    # ------------------------------------------------------------------
    def set_reader(self, reader: ParquetReader | None) -> None:
        self.cancel()
        if self._running:
            QThreadPool.globalInstance().waitForDone(5000)
            QApplication.processEvents()
        if self._profiler:
            self._profiler.close()
            self._profiler = None
        self._finish()
        self.reader = reader
        self.set_filter("")
        self.combo.blockSignals(True)
        self.combo.clear()
        self.combo.blockSignals(False)
        self.table.setRowCount(0)
        self.info.setText("")
        if reader is None:
            return
        md = reader.metadata
        self._infos = row_group_infos(md)[:MAX_GROUPS]
        self.combo.blockSignals(True)
        for path in leaf_paths(md):
            top = path.split(".")[0]
            cat = type_colors.type_category(self._leaf_type(path)) if top in reader.all_columns else "other"
            self.combo.addItem(type_colors.dot_icon(cat), path, path)
        self.combo.blockSignals(False)
        n = md.num_row_groups
        sizes = [i.rows for i in self._infos]
        text = f"{n:,} row groups · {min(sizes):,} to {max(sizes):,} rows each" if sizes else "No row groups"
        if n > MAX_GROUPS:
            text += f" (showing the first {MAX_GROUPS:,})"
        self.info.setText(text + ". Double-click a group to jump to its first row.")
        self._fill_column()

    def _leaf_type(self, path: str) -> pa.DataType:
        """Arrow type of a leaf path such as ``address.city`` (falls back to the top-level type)."""
        parts = path.split(".")
        t = self.reader.column_type(parts[0])
        for p in parts[1:]:
            if pa.types.is_struct(t) and t.get_field_index(p) >= 0:
                t = t.field(t.get_field_index(p)).type
            elif (pa.types.is_list(t) or pa.types.is_large_list(t)) and p in ("list", "element", "item"):
                t = t.value_type if p != "list" else t
            else:
                break
        return t

    def set_filter(self, where: str) -> None:
        self.where = (where or "").strip()
        self.use_filter.setEnabled(bool(self.where))
        self.use_filter.setToolTip(
            f"Count only rows matching: {self.where}" if self.where else "No filter is applied in the filter bar")

    def refresh_colors(self) -> None:
        if not self.reader:
            return
        dark = type_colors.is_dark(self.palette())
        for i in range(self.combo.count()):
            path = self.combo.itemData(i)
            cat = type_colors.type_category(self._leaf_type(path))
            self.combo.setItemIcon(i, type_colors.dot_icon(cat, dark))
        self.table.viewport().update()

    @property
    def column(self) -> str | None:
        return self.combo.currentData()

    # ------------------------------------------------------------------
    def _fill_column(self) -> None:
        """Footer columns: group sizes plus the chosen column's chunk stats."""
        if not self.reader or self.column is None:
            return
        self.last_scan = None
        stats = chunk_stats(self.reader.metadata, self.column)
        self.table.setSortingEnabled(False)
        self.table.setColumnCount(len(BASE_HEADERS))
        self.table.setHorizontalHeaderLabels(BASE_HEADERS)
        self._header_tips()
        self.table.setRowCount(len(self._infos))
        peak = max((i.compressed for i in self._infos), default=0) or 1
        peak_rows = max((i.rows for i in self._infos), default=0) or 1
        for r, (g, s) in enumerate(zip(self._infos, stats)):
            vals = [
                _item(str(g.index), g.index, align_right=True),
                _item(f"{g.first_row:,}", g.first_row, align_right=True),
                _item(f"{g.rows:,}", g.rows, g.rows / peak_rows, True),
                _item(human_bytes(g.compressed), g.compressed, g.compressed / peak, True),
                _item(f"{g.ratio:.1f}x" if g.ratio else "", g.ratio or 0, align_right=True),
                _item("" if s.nulls is None else f"{s.nulls:,}", s.nulls, align_right=True),
                _item("" if not s.has_min_max else format_value(s.min), s.min),
                _item("" if not s.has_min_max else format_value(s.max), s.max),
                _item(human_bytes(s.compressed), s.compressed, align_right=True),
                _item(s.encodings),
            ]
            for c, it in enumerate(vals):
                self.table.setItem(r, c, it)
        self.table.resizeColumnsToContents()
        for c in range(self.table.columnCount()):
            self.table.setColumnWidth(c, min(max(self.table.columnWidth(c), 70), 220))
        self.table.setSortingEnabled(True)
        self.table.sortByColumn(0, Qt.AscendingOrder)

    def _header_tips(self) -> None:
        for c in range(self.table.columnCount()):
            item = self.table.horizontalHeaderItem(c)
            if item is not None and item.text() in HEADER_TIPS:
                item.setToolTip(HEADER_TIPS[item.text()])

    def _double_clicked(self, row: int, _col: int) -> None:
        it = self.table.item(row, 1)
        if it is not None and it.data(SORT_ROLE) is not None:
            self.gotoRow.emit(int(it.data(SORT_ROLE)))

    # ------------------------------------------------------------------ scan
    def scan(self) -> None:
        if not self.reader or self._running or self.column is None:
            return
        mapped = scan_expression(self.column, self.reader.all_columns,
                                 {c for c in self.reader.all_columns if pa.types.is_struct(self.reader.column_type(c))})
        if mapped is None:
            self.info.setText(f"Can't scan '{self.column}'.")
            return
        expr, min_max = mapped
        if self._profiler is None:
            self._profiler = ColumnProfiler(self.reader.source, memory_limit=self.memory_limit,
                                            metadata=self.reader.metadata)
        self._profiler.reset()
        where = self.where if (self.where and self.use_filter.isChecked()) else ""
        # live-row numbering (deleted rows of a table don't count), as in the table view
        first_rows = list(self.reader.row_group_offsets[:-1])
        task = Task(self._profiler.row_group_stats, expr, first_rows, self.reader.num_rows, where, min_max)
        task.signals.finished.connect(lambda res, where=where: self._scan_done(res, where))
        task.signals.failed.connect(self._scan_failed)
        self._running = True
        self.btn_scan.setEnabled(False)
        self.btn_cancel.setEnabled(True)
        self.combo.setEnabled(False)
        self.progress.setRange(0, 100)
        self.progress.setValue(0)
        self.progress.show()
        self._timer.start()
        text = f"Scanning '{self.column}' by row group" + (" (filtered rows)…" if where else "…")
        self.info.setText(text)
        self.status.emit(text)
        self._task = task
        QThreadPool.globalInstance().start(task)

    def cancel(self) -> None:
        if self._running and self._profiler:
            self._profiler.interrupt()

    @property
    def running(self) -> bool:
        return self._running

    def _poll(self) -> None:
        if self._profiler and self._running:
            p = self._profiler.progress()
            if p is not None:
                self.progress.setValue(int(p))

    def _finish(self) -> None:
        self._running = False
        self._task = None
        self._timer.stop()
        self.progress.hide()
        self.btn_scan.setEnabled(True)
        self.btn_cancel.setEnabled(False)
        self.combo.setEnabled(True)

    def _scan_failed(self, msg: str) -> None:
        self._finish()
        first = msg.strip().splitlines()[0] if msg.strip() else "error"
        self.info.setText("Scan cancelled." if "interrupt" in msg.lower() else f"Scan failed: {first}")
        self.status.emit(self.info.text())

    def _scan_done(self, result: list[dict], where: str) -> None:
        self._finish()
        self.last_scan = result
        self.table.setSortingEnabled(False)
        self.table.sortByColumn(0, Qt.AscendingOrder)  # rows back in group order before adding columns
        base = len(BASE_HEADERS)
        headers = list(SCAN_HEADERS)
        if where:
            headers[0] = "Matching rows"
        self.table.setColumnCount(base + len(headers))
        self.table.setHorizontalHeaderLabels(BASE_HEADERS + headers)
        self._header_tips()
        peak = max((d["Rows"] or 0 for d in result), default=0) or 1
        for r in range(self.table.rowCount()):
            g = int(self.table.item(r, 0).data(SORT_ROLE))
            if g >= len(result):
                continue
            d = result[g]
            vals = [
                _item(f"{d['Rows']:,}", d["Rows"], (d["Rows"] or 0) / peak, True),
                _item(f"{d['Nulls']:,}", d["Nulls"], align_right=True),
                _item("" if d.get("Min") is None else format_value(d["Min"]), d.get("Min")),
                _item("" if d.get("Max") is None else format_value(d["Max"]), d.get("Max")),
                _item("" if d.get("Distinct (approx.)") is None else f"{d['Distinct (approx.)']:,}",
                      d.get("Distinct (approx.)"), align_right=True),
            ]
            for c, it in enumerate(vals):
                self.table.setItem(r, base + c, it)
        for c in range(base, self.table.columnCount()):
            self.table.resizeColumnToContents(c)
            self.table.setColumnWidth(c, min(max(self.table.columnWidth(c), 70), 220))
        self.table.setSortingEnabled(True)
        total = sum(d["Rows"] or 0 for d in result)
        if where:
            hit = sum(1 for d in result if d["Rows"])
            text = f"{total:,} rows match the filter, in {hit:,} of {len(result):,} row groups."
        else:
            text = f"Scanned '{self.column}' in {len(result):,} row groups."
        self.info.setText(text)
        self.status.emit(text)

    def shutdown(self) -> None:
        self.cancel()
        QThreadPool.globalInstance().waitForDone(5000)
        QApplication.processEvents()
        if self._profiler:
            self._profiler.close()
            self._profiler = None
