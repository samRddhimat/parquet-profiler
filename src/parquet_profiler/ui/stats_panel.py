"""Column statistics: instant footer stats plus on-demand DuckDB profiles run in the background."""

from __future__ import annotations

from PySide6.QtCore import Qt, QThreadPool, Signal
from PySide6.QtWidgets import (
    QComboBox,
    QHBoxLayout,
    QHeaderView,
    QLabel,
    QPushButton,
    QSpinBox,
    QSplitter,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
    QWidget,
)

from ..core.reader import ParquetReader
from ..core.stats import ColumnProfile, ColumnProfiler, footer_column_stats, human_bytes
from .table_model import format_value
from .workers import Task

FOOTER_HEADERS = ["Column", "Physical", "Logical", "Nulls", "Min", "Max", "Compressed", "Uncompressed", "Ratio", "Encodings", "Codec"]


def _ro_table(cols: list[str]) -> QTableWidget:
    t = QTableWidget(0, len(cols))
    t.setHorizontalHeaderLabels(cols)
    t.verticalHeader().hide()
    t.setEditTriggers(QTableWidget.NoEditTriggers)
    t.setSelectionBehavior(QTableWidget.SelectRows)
    t.setAlternatingRowColors(True)
    t.horizontalHeader().setStretchLastSection(True)
    t.setWordWrap(False)
    t.verticalHeader().setDefaultSectionSize(22)
    return t


class StatsPanel(QWidget):
    profileFinished = Signal(object)  # ColumnProfile
    status = Signal(str)

    def __init__(self, parent=None):
        super().__init__(parent)
        self.reader: ParquetReader | None = None
        self._profiler: ColumnProfiler | None = None
        self._running = False

        # left: footer stats
        self.footer = _ro_table(FOOTER_HEADERS)
        self.footer.setSortingEnabled(True)
        self.footer.itemSelectionChanged.connect(self._sync_combo_from_footer)
        left = QWidget()
        ll = QVBoxLayout(left)
        ll.setContentsMargins(0, 0, 0, 0)
        ll.addWidget(QLabel("Footer statistics (from metadata, no data read)"))
        ll.addWidget(self.footer)

        # right: on-demand profile
        self.combo = QComboBox()
        self.combo.setMinimumContentsLength(14)
        self.top_n = QSpinBox(minimum=0, maximum=1000, value=10, prefix="Top ")
        self.btn_run = QPushButton("Profile column")
        self.btn_cancel = QPushButton("Cancel")
        self.btn_cancel.setEnabled(False)
        self.btn_run.clicked.connect(self.run_profile)
        self.btn_cancel.clicked.connect(self.cancel)
        self.state = QLabel("Pick a column and press Profile (full scan of that column via DuckDB).")
        self.state.setWordWrap(True)
        self.metrics = _ro_table(["Metric", "Value"])
        self.top = _ro_table(["Value", "Count", "%"])
        self.metrics.horizontalHeader().setSectionResizeMode(0, QHeaderView.ResizeToContents)

        ctl = QHBoxLayout()
        ctl.addWidget(self.combo, 1)
        ctl.addWidget(self.top_n)
        ctl.addWidget(self.btn_run)
        ctl.addWidget(self.btn_cancel)
        results = QSplitter(Qt.Horizontal)
        results.addWidget(self.metrics)
        results.addWidget(self.top)
        right = QWidget()
        rl = QVBoxLayout(right)
        rl.setContentsMargins(0, 0, 0, 0)
        rl.addLayout(ctl)
        rl.addWidget(self.state)
        rl.addWidget(results, 1)

        split = QSplitter(Qt.Horizontal)
        split.addWidget(left)
        split.addWidget(right)
        split.setStretchFactor(0, 3)
        split.setStretchFactor(1, 2)
        lay = QVBoxLayout(self)
        lay.setContentsMargins(4, 4, 4, 4)
        lay.addWidget(split)

    # ------------------------------------------------------------------
    def set_reader(self, reader: ParquetReader | None) -> None:
        self.cancel()
        if self._profiler:
            self._profiler.close()
            self._profiler = None
        self.reader = reader
        self.footer.setSortingEnabled(False)
        self.footer.setRowCount(0)
        self.combo.clear()
        self.metrics.setRowCount(0)
        self.top.setRowCount(0)
        if reader is None:
            return
        stats = footer_column_stats(reader.metadata)
        self.footer.setRowCount(len(stats))
        for r, s in enumerate(stats):
            ratio = f"{s.uncompressed_bytes / s.compressed_bytes:.1f}x" if s.compressed_bytes else ""
            vals = [
                s.path, s.physical_type, s.logical_type,
                "" if s.null_count is None else f"{s.null_count:,}",
                "" if s.min is None else format_value(s.min),
                "" if s.max is None else format_value(s.max),
                human_bytes(s.compressed_bytes), human_bytes(s.uncompressed_bytes), ratio,
                s.encodings, s.compression,
            ]
            for c, v in enumerate(vals):
                self.footer.setItem(r, c, QTableWidgetItem(v))
        self.footer.resizeColumnsToContents()
        for c in range(self.footer.columnCount()):
            self.footer.setColumnWidth(c, min(self.footer.columnWidth(c), 260))
        self.footer.horizontalHeader().setSortIndicator(-1, Qt.AscendingOrder)  # keep file order
        self.footer.setSortingEnabled(True)
        for name in reader.all_columns:
            self.combo.addItem(f"{name}  ({reader.column_type(name)})", name)

    def _sync_combo_from_footer(self) -> None:
        items = self.footer.selectedItems()
        if not items:
            return
        top_level = self.footer.item(items[0].row(), 0).text().split(".")[0]
        i = self.combo.findData(top_level)
        if i >= 0:
            self.combo.setCurrentIndex(i)

    # ------------------------------------------------------------------
    def run_profile(self) -> None:
        if not self.reader or self._running:
            return
        column = self.combo.currentData()
        if column is None:
            return
        if self._profiler is None:
            self._profiler = ColumnProfiler(self.reader.source)
        self._running = True
        self.btn_run.setEnabled(False)
        self.btn_cancel.setEnabled(True)
        self.state.setText(f"Profiling '{column}'…")
        self.status.emit(f"Profiling column '{column}'…")
        task = Task(self._profiler.profile, column, self.reader.column_type(column), self.top_n.value())
        task.signals.finished.connect(self._on_done)
        task.signals.failed.connect(self._on_failed)
        self._task = task  # keep alive until finished
        QThreadPool.globalInstance().start(task)

    def cancel(self) -> None:
        if self._running and self._profiler:
            self._profiler.interrupt()

    def _finish(self) -> None:
        self._running = False
        self.btn_run.setEnabled(True)
        self.btn_cancel.setEnabled(False)

    def _on_failed(self, msg: str) -> None:
        self._finish()
        first = msg.strip().splitlines()[0] if msg.strip() else "error"
        self.state.setText("Cancelled." if "interrupt" in msg.lower() else f"Failed: {first}")
        self.status.emit(self.state.text())

    def _on_done(self, prof: ColumnProfile) -> None:
        self._finish()
        self.state.setText(f"Profile of '{prof.column}'")
        self.status.emit(f"Profiled '{prof.column}'")
        self.metrics.setRowCount(len(prof.metrics))
        for r, (k, v) in enumerate(prof.metrics.items()):
            text = f"{v:,}" if isinstance(v, int) and not isinstance(v, bool) else (
                f"{v:,.6f}".rstrip("0").rstrip(".") if isinstance(v, float) else format_value(v))
            self.metrics.setItem(r, 0, QTableWidgetItem(k))
            self.metrics.setItem(r, 1, QTableWidgetItem(text))
        total = prof.metrics.get("Rows") or 0
        self.top.setRowCount(len(prof.top_values))
        for r, (v, c) in enumerate(prof.top_values):
            self.top.setItem(r, 0, QTableWidgetItem(format_value(v)))
            self.top.setItem(r, 1, QTableWidgetItem(f"{c:,}"))
            self.top.setItem(r, 2, QTableWidgetItem(f"{100 * c / total:.2f}" if total else ""))
        self.profileFinished.emit(prof)

    def shutdown(self) -> None:
        self.cancel()
        QThreadPool.globalInstance().waitForDone(3000)
        if self._profiler:
            self._profiler.close()
            self._profiler = None
