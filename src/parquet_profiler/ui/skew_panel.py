"""Key skew panel: tick one or more key columns, press Check, see whether a few keys dominate.

Runs on a worker thread (cancellable) with DuckDB, optionally on the rows that
match the filter bar. The latest result is kept so the HTML report can include it.
"""

from __future__ import annotations

from PySide6.QtCore import Qt, QThreadPool, QTimer, Signal
from PySide6.QtWidgets import (
    QApplication,
    QCheckBox,
    QHBoxLayout,
    QHeaderView,
    QLabel,
    QLineEdit,
    QListWidget,
    QListWidgetItem,
    QProgressBar,
    QPushButton,
    QSpinBox,
    QSplitter,
    QStyle,
    QTableWidget,
    QVBoxLayout,
    QWidget,
)

from ..core.profile import WARNING, ColumnProfiler
from ..core.reader import ParquetReader
from ..core.skew import KeySkew
from . import type_colors
from .row_group_panel import _BarDelegate, _item
from .stats_panel import format_metric
from .table_model import format_value
from .workers import Task


def _table(headers: list[str]) -> QTableWidget:
    t = QTableWidget(0, len(headers))
    t.setHorizontalHeaderLabels(headers)
    t.verticalHeader().hide()
    t.setEditTriggers(QTableWidget.NoEditTriggers)
    t.setSelectionBehavior(QTableWidget.SelectRows)
    t.setAlternatingRowColors(True)
    t.setWordWrap(False)
    t.verticalHeader().setDefaultSectionSize(22)
    t.horizontalHeader().setStretchLastSection(True)
    t.setItemDelegate(_BarDelegate(t))
    return t


class SkewPanel(QWidget):
    status = Signal(str)
    finished = Signal(object)  # KeySkew

    def __init__(self, parent=None, memory_limit: str = "512MB"):
        super().__init__(parent)
        self.reader: ParquetReader | None = None
        self.memory_limit = memory_limit
        self._profiler: ColumnProfiler | None = None
        self._running = False
        self._task: Task | None = None
        self.where = ""
        self.last_result: KeySkew | None = None

        # left: key column picker
        self.search = QLineEdit(placeholderText="Find column…")
        self.search.setClearButtonEnabled(True)
        self.search.textChanged.connect(self._filter_list)
        self.columns = QListWidget()
        self.columns.setToolTip("Tick the column(s) that make up the key. Several ticks = a composite key.")
        self.columns.itemChanged.connect(self._update_key_label)
        self.key_label = QLabel("Key: (none)")
        self.key_label.setWordWrap(True)
        left = QWidget()
        ll = QVBoxLayout(left)
        ll.setContentsMargins(0, 0, 0, 0)
        ll.addWidget(QLabel("Key columns"))
        ll.addWidget(self.search)
        ll.addWidget(self.columns, 1)
        ll.addWidget(self.key_label)

        # right: controls + results
        self.top_n = QSpinBox(minimum=1, maximum=10_000, value=20, prefix="Top ")
        self.top_n.setToolTip("How many of the heaviest keys to list")
        self.use_filter = QCheckBox("Only filtered rows")
        self.use_filter.setChecked(True)
        self.use_filter.setEnabled(False)
        self.btn_run = QPushButton("Check skew")
        self.btn_cancel = QPushButton("Cancel")
        self.btn_cancel.setEnabled(False)
        self.btn_run.clicked.connect(self.run)
        self.btn_cancel.clicked.connect(self.cancel)
        self.state = QLabel("Tick the key column(s) used to group, join or partition the data, then press Check skew.")
        self.state.setWordWrap(True)
        self.progress = QProgressBar()
        self.progress.setMaximumHeight(12)
        self.progress.setTextVisible(False)
        self.progress.hide()
        self._timer = QTimer(self, interval=250, timeout=self._poll)

        self.flags = QListWidget()
        self.flags.setMaximumHeight(60)
        self.summary = _table(["Measure", "Value"])
        self.summary.horizontalHeader().setSectionResizeMode(0, QHeaderView.ResizeToContents)
        self.top = _table(["Key", "Rows", "Share %", "Cumulative %"])
        self.bands = _table(["Rows per key", "Keys", "Rows", "Share of rows %"])
        self.bands.setToolTip("How many keys are small, medium or large, and how many rows they hold")

        ctl = QHBoxLayout()
        ctl.addStretch(1)
        ctl.addWidget(self.top_n)
        ctl.addWidget(self.use_filter)
        ctl.addWidget(self.btn_run)
        ctl.addWidget(self.btn_cancel)
        side = QSplitter(Qt.Vertical)
        side.addWidget(self.summary)
        side.addWidget(self.bands)
        results = QSplitter(Qt.Horizontal)
        results.addWidget(side)
        results.addWidget(self.top)
        results.setStretchFactor(0, 2)
        results.setStretchFactor(1, 3)
        right = QWidget()
        rl = QVBoxLayout(right)
        rl.setContentsMargins(0, 0, 0, 0)
        rl.addLayout(ctl)
        rl.addWidget(self.state)
        rl.addWidget(self.progress)
        rl.addWidget(self.flags)
        rl.addWidget(results, 1)

        split = QSplitter(Qt.Horizontal)
        split.addWidget(left)
        split.addWidget(right)
        split.setStretchFactor(0, 1)
        split.setStretchFactor(1, 4)
        lay = QVBoxLayout(self)
        lay.setContentsMargins(4, 4, 4, 4)
        lay.addWidget(split)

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
        self.last_result = None
        self.set_filter("")
        self.columns.blockSignals(True)
        self.columns.clear()
        self._clear()
        if reader is not None:
            for name in reader.all_columns:
                cat = type_colors.type_category(reader.column_type(name))
                it = QListWidgetItem(type_colors.dot_icon(cat), name)
                it.setData(Qt.UserRole, name)
                it.setFlags(it.flags() | Qt.ItemIsUserCheckable)
                it.setCheckState(Qt.Unchecked)
                it.setToolTip(f"{reader.column_type(name)}  ({type_colors.LABELS[cat]})")
                self.columns.addItem(it)
        self.columns.blockSignals(False)
        self._update_key_label()

    def set_filter(self, where: str) -> None:
        self.where = (where or "").strip()
        self.use_filter.setEnabled(bool(self.where))
        self.use_filter.setToolTip(
            f"Count only rows matching: {self.where}" if self.where else "No filter is applied in the filter bar")

    def set_key(self, columns: list[str]) -> None:
        """Tick exactly ``columns`` (in file order)."""
        self.columns.blockSignals(True)
        for i in range(self.columns.count()):
            it = self.columns.item(i)
            it.setCheckState(Qt.Checked if it.data(Qt.UserRole) in columns else Qt.Unchecked)
        self.columns.blockSignals(False)
        self._update_key_label()

    @property
    def key(self) -> list[str]:
        return [self.columns.item(i).data(Qt.UserRole) for i in range(self.columns.count())
                if self.columns.item(i).checkState() == Qt.Checked]

    def refresh_colors(self) -> None:
        if not self.reader:
            return
        dark = type_colors.is_dark(self.palette())
        for i in range(self.columns.count()):
            it = self.columns.item(i)
            cat = type_colors.type_category(self.reader.column_type(it.data(Qt.UserRole)))
            it.setIcon(type_colors.dot_icon(cat, dark))

    def _filter_list(self, text: str) -> None:
        t = text.strip().lower()
        for i in range(self.columns.count()):
            it = self.columns.item(i)
            it.setHidden(bool(t) and t not in it.text().lower())

    def _update_key_label(self, *_):
        k = self.key
        self.key_label.setText("Key: " + (" + ".join(k) if k else "(none)"))
        self.btn_run.setEnabled(bool(k) and not self._running and self.reader is not None)

    def _clear(self) -> None:
        self.flags.clear()
        self.summary.setRowCount(0)
        self.top.setRowCount(0)
        self.bands.setRowCount(0)

    # ------------------------------------------------------------------
    def run(self) -> None:
        if not self.reader or self._running or not self.key:
            return
        if self._profiler is None:
            self._profiler = ColumnProfiler(self.reader.source, memory_limit=self.memory_limit,
                                            metadata=self.reader.metadata)
        self._profiler.reset()
        key = self.key
        where = self.where if (self.where and self.use_filter.isChecked()) else ""
        task = Task(self._profiler.key_skew, key, self.top_n.value(), where)
        task.signals.finished.connect(self._done)
        task.signals.failed.connect(self._failed)
        self._running = True
        self.btn_run.setEnabled(False)
        self.btn_cancel.setEnabled(True)
        self.columns.setEnabled(False)
        self.progress.setRange(0, 100)
        self.progress.setValue(0)
        self.progress.show()
        self._timer.start()
        text = f"Counting rows per key {' + '.join(key)}" + (" (filtered rows)…" if where else "…")
        self.state.setText(text)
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
        self.btn_cancel.setEnabled(False)
        self.columns.setEnabled(True)
        self._update_key_label()

    def _failed(self, msg: str) -> None:
        self._finish()
        first = msg.strip().splitlines()[0] if msg.strip() else "error"
        self.state.setText("Cancelled." if "interrupt" in msg.lower() else f"Failed: {first}")
        self.status.emit(self.state.text())

    def _done(self, res: KeySkew) -> None:
        self._finish()
        self.last_result = res
        self._clear()
        scope = f" (rows matching {res.where})" if res.where else ""
        self.state.setText(f"Key skew of {res.key_label}{scope}")
        self.status.emit(f"Checked key skew of {res.key_label}")

        warn = self.style().standardIcon(QStyle.SP_MessageBoxWarning)
        info = self.style().standardIcon(QStyle.SP_MessageBoxInformation)
        for f in sorted(res.flags, key=lambda f: f.level != WARNING):
            prefix = "Warning: " if f.level == WARNING else "Note: "
            self.flags.addItem(QListWidgetItem(warn if f.level == WARNING else info, prefix + f.message))

        summary = res.summary()
        self.summary.setRowCount(len(summary))
        for r, (k, v) in enumerate(summary.items()):
            self.summary.setItem(r, 0, _item(k))
            self.summary.setItem(r, 1, _item(format_metric(v), align_right=True))

        # heaviest keys: one column per key column, then rows, share, cumulative share
        headers = list(res.columns) + ["Rows", "Share %", "Cumulative %"]
        self.top.setSortingEnabled(False)
        self.top.setColumnCount(len(headers))
        self.top.setHorizontalHeaderLabels(headers)
        self.top.setRowCount(len(res.top_keys))
        peak = res.top_keys[0][1] if res.top_keys else 1
        cum = 0
        n = len(res.columns)
        for r, (key, c) in enumerate(res.top_keys):
            cum += c
            for i, v in enumerate(key):
                self.top.setItem(r, i, _item(format_value(v), v))
            self.top.setItem(r, n, _item(f"{c:,}", c, c / peak, True))
            self.top.setItem(r, n + 1, _item(f"{100 * c / res.rows:.2f}", c, align_right=True))
            self.top.setItem(r, n + 2, _item(f"{100 * cum / res.rows:.2f}", cum, align_right=True))
        self.top.resizeColumnsToContents()
        for c in range(self.top.columnCount()):
            self.top.setColumnWidth(c, min(max(self.top.columnWidth(c), 70), 260))

        self.bands.setRowCount(len(res.bands))
        top_rows = max((b.rows for b in res.bands), default=1) or 1
        for r, b in enumerate(res.bands):
            self.bands.setItem(r, 0, _item(b.label, b.low))
            self.bands.setItem(r, 1, _item(f"{b.keys:,}", b.keys, align_right=True))
            self.bands.setItem(r, 2, _item(f"{b.rows:,}", b.rows, b.rows / top_rows, True))
            self.bands.setItem(r, 3, _item(f"{100 * b.rows / res.rows:.2f}" if res.rows else "", b.rows,
                                           align_right=True))
        self.finished.emit(res)

    def shutdown(self) -> None:
        self.cancel()
        QThreadPool.globalInstance().waitForDone(5000)
        QApplication.processEvents()
        if self._profiler:
            self._profiler.close()
            self._profiler = None
