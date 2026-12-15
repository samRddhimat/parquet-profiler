"""Column statistics: instant footer stats plus on-demand deep profiles run in the background.

Left: footer statistics of every leaf column, with quick quality flags (all
null, constant, mostly null) that need no data read.

Right: a deep profile of one column (metrics, quality flags, histogram, most
common values), optionally limited to the rows matching the active filter, and
**Save report…**, which profiles every shown column and writes an HTML file.
Both run on a worker thread and can be cancelled.
"""

from __future__ import annotations

import os
from datetime import datetime

from PySide6.QtCore import Qt, QThreadPool, QTimer, Signal
from PySide6.QtWidgets import (
    QApplication,
    QCheckBox,
    QComboBox,
    QHBoxLayout,
    QHeaderView,
    QLabel,
    QListWidget,
    QListWidgetItem,
    QProgressBar,
    QPushButton,
    QSpinBox,
    QSplitter,
    QStyle,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
    QWidget,
)

from .. import __version__
from ..core.profile import DEFAULT_BINS, WARNING, ColumnProfile, ColumnProfiler, footer_flags
from ..core.reader import ParquetReader
from ..core.report import write_report
from ..core.rowgroups import row_group_infos
from ..core.stats import file_summary, footer_column_stats, human_bytes
from . import type_colors
from .histogram_view import HistogramView
from .table_model import format_value
from .workers import Task

FOOTER_HEADERS = ["Column", "Physical", "Logical", "Nulls", "Min", "Max", "Compressed", "Uncompressed", "Ratio",
                  "Encodings", "Codec", "Flags"]

HIST_TITLES = {"value": "Distribution", "time": "Distribution over time", "length": "Length distribution"}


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


def format_metric(v) -> str:
    if isinstance(v, bool):
        return format_value(v)
    if isinstance(v, int):
        return f"{v:,}"
    if isinstance(v, float):
        return f"{v:,.6f}".rstrip("0").rstrip(".")
    return format_value(v)


def default_report_name(reader: ParquetReader) -> str:
    return os.path.splitext(reader.source.display_name)[0] + "_profile.html"


class StatsPanel(QWidget):
    profileFinished = Signal(object)  # ColumnProfile
    reportFinished = Signal(str)  # path of the saved HTML report
    reportRequested = Signal()  # "Save report…" pressed; the main window asks for a file name
    status = Signal(str)

    def __init__(self, parent=None, memory_limit: str = "512MB"):
        super().__init__(parent)
        self.reader: ParquetReader | None = None
        self.memory_limit = memory_limit
        self._profiler: ColumnProfiler | None = None
        self._running = False
        self._task: Task | None = None
        self._report_columns = 1
        self.where = ""  # the active filter of the main table ("" = none)
        self.last_profile: ColumnProfile | None = None
        self.skew_provider = None  # callable returning KeySkew results to add to the report

        # left: footer stats
        self.footer = _ro_table(FOOTER_HEADERS)
        self.footer.setSortingEnabled(True)
        self.footer.itemSelectionChanged.connect(self._sync_combo_from_footer)
        left = QWidget()
        ll = QVBoxLayout(left)
        ll.setContentsMargins(0, 0, 0, 0)
        ll.addWidget(QLabel("Footer statistics (from metadata, no data read)"))
        ll.addWidget(self.footer)

        # right: controls
        self.combo = QComboBox()
        self.combo.setMinimumContentsLength(14)
        self.top_n = QSpinBox(minimum=0, maximum=1000, value=10, prefix="Top ")
        self.top_n.setToolTip("How many of the most common values to list")
        self.bins = QSpinBox(minimum=0, maximum=200, value=DEFAULT_BINS, suffix=" bins")
        self.bins.setToolTip("Histogram bins (0 = no histogram)")
        self.use_filter = QCheckBox("Only filtered rows")
        self.use_filter.setChecked(True)
        self.use_filter.setEnabled(False)
        self.use_filter.setToolTip("No filter is applied in the filter bar")
        self.btn_run = QPushButton("Profile column")
        self.btn_report = QPushButton("Save report…")
        self.btn_report.setToolTip("Profile every shown column and save the result as an HTML page")
        self.btn_cancel = QPushButton("Cancel")
        self.btn_cancel.setEnabled(False)
        self.btn_run.clicked.connect(self.run_profile)
        self.btn_cancel.clicked.connect(self.cancel)
        self.btn_report.clicked.connect(self.reportRequested)
        self.state = QLabel()
        self.state.setWordWrap(True)
        self.progress = QProgressBar()
        self.progress.setMaximumHeight(12)
        self.progress.setTextVisible(False)
        self.progress.hide()
        self._progress_timer = QTimer(self, interval=250, timeout=self._poll_progress)

        # right: results
        self.flags = QListWidget()
        self.flags.setMaximumHeight(60)
        self.flags.setToolTip("Data quality flags")
        self.metrics = _ro_table(["Metric", "Value"])
        self.metrics.horizontalHeader().setSectionResizeMode(0, QHeaderView.ResizeToContents)
        self.hist = HistogramView()
        self.top = _ro_table(["Value", "Count", "%"])

        ctl = QHBoxLayout()
        ctl.addWidget(self.combo, 1)
        ctl.addWidget(self.top_n)
        ctl.addWidget(self.bins)
        ctl.addWidget(self.use_filter)
        ctl.addWidget(self.btn_run)
        ctl.addWidget(self.btn_report)
        ctl.addWidget(self.btn_cancel)
        dist = QSplitter(Qt.Vertical)
        dist.addWidget(self.hist)
        dist.addWidget(self.top)
        results = QSplitter(Qt.Horizontal)
        results.addWidget(self.metrics)
        results.addWidget(dist)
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
        split.setStretchFactor(0, 2)
        split.setStretchFactor(1, 3)
        lay = QVBoxLayout(self)
        lay.setContentsMargins(4, 4, 4, 4)
        lay.addWidget(split)
        self._idle_text()

    def _idle_text(self) -> None:
        self.state.setText("Pick a column and press Profile: histogram, most common values and quality checks, "
                           "streamed with DuckDB.")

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
        self.footer.setSortingEnabled(False)
        self.footer.setRowCount(0)
        self.combo.clear()
        self._clear_results()
        self._idle_text()
        if reader is None:
            return
        stats = footer_column_stats(reader.metadata)
        warn_icon = self.style().standardIcon(QStyle.SP_MessageBoxWarning)
        self.footer.setRowCount(len(stats))
        for r, s in enumerate(stats):
            ratio = f"{s.uncompressed_bytes / s.compressed_bytes:.1f}x" if s.compressed_bytes else ""
            flags = footer_flags(s, reader.num_rows)
            vals = [
                s.path, s.physical_type, s.logical_type,
                "" if s.null_count is None else f"{s.null_count:,}",
                "" if s.min is None else format_value(s.min),
                "" if s.max is None else format_value(s.max),
                human_bytes(s.compressed_bytes), human_bytes(s.uncompressed_bytes), ratio,
                s.encodings, s.compression, ", ".join(f.message for f in flags),
            ]
            for c, v in enumerate(vals):
                item = QTableWidgetItem(v)
                if c == len(vals) - 1 and any(f.level == WARNING for f in flags):
                    item.setIcon(warn_icon)
                self.footer.setItem(r, c, item)
        self.footer.resizeColumnsToContents()
        for c in range(self.footer.columnCount()):
            self.footer.setColumnWidth(c, min(self.footer.columnWidth(c), 260))
        self.footer.horizontalHeader().setSortIndicator(-1, Qt.AscendingOrder)  # keep file order
        self.footer.setSortingEnabled(True)
        for name in reader.all_columns:
            cat = type_colors.type_category(reader.column_type(name))
            self.combo.addItem(type_colors.dot_icon(cat), f"{name}  ({reader.column_type(name)})", name)

    def set_filter(self, where: str) -> None:
        """Tell the panel which filter the table shows, so profiles can use it."""
        self.where = (where or "").strip()
        self.use_filter.setEnabled(bool(self.where))
        self.use_filter.setToolTip(
            f"Profile only rows matching: {self.where}" if self.where else "No filter is applied in the filter bar")

    @property
    def active_where(self) -> str:
        return self.where if (self.where and self.use_filter.isChecked()) else ""

    def refresh_colors(self) -> None:
        dark = type_colors.is_dark(self.palette())
        if self.reader:
            for i in range(self.combo.count()):
                cat = type_colors.type_category(self.reader.column_type(self.combo.itemData(i)))
                self.combo.setItemIcon(i, type_colors.dot_icon(cat, dark))
        self.hist.update()

    def _sync_combo_from_footer(self) -> None:
        items = self.footer.selectedItems()
        if not items:
            return
        top_level = self.footer.item(items[0].row(), 0).text().split(".")[0]
        i = self.combo.findData(top_level)
        if i >= 0:
            self.combo.setCurrentIndex(i)

    def _clear_results(self) -> None:
        self.metrics.setRowCount(0)
        self.top.setRowCount(0)
        self.flags.clear()
        self.hist.clear()

    # ------------------------------------------------------------------
    def _ensure_profiler(self) -> ColumnProfiler:
        if self._profiler is None:
            self._profiler = ColumnProfiler(self.reader.source, memory_limit=self.memory_limit,
                                            metadata=self.reader.metadata)
        return self._profiler

    def _start(self, task: Task, text: str, determinate: bool = False) -> None:
        self._running = True
        self.btn_run.setEnabled(False)
        self.btn_report.setEnabled(False)
        self.btn_cancel.setEnabled(True)
        self.state.setText(text)
        self.status.emit(text)
        self.progress.setRange(0, 1000 if determinate else 0)
        self.progress.setValue(0)
        self.progress.show()
        self._progress_timer.start()
        self._task = task  # keep alive until finished
        QThreadPool.globalInstance().start(task)

    def run_profile(self) -> None:
        if not self.reader or self._running:
            return
        column = self.combo.currentData()
        if column is None:
            return
        prof = self._ensure_profiler()
        prof.reset()
        where = self.active_where
        task = Task(prof.profile, column, self.reader.column_type(column), self.top_n.value(), self.bins.value(), where)
        task.signals.finished.connect(self._on_done)
        task.signals.failed.connect(self._on_failed)
        self._start(task, f"Profiling '{column}'" + (" (filtered rows)…" if where else "…"))

    def save_report(self, path: str, columns: list[str] | None = None) -> None:
        """Profile ``columns`` (default: all) and write an HTML report to ``path``, in the background."""
        if not self.reader or self._running:
            return
        reader = self.reader
        cols = [c for c in (columns or reader.all_columns) if c in reader.all_columns]
        prof = self._ensure_profiler()
        prof.reset()
        where = self.active_where
        top_n, bins = self.top_n.value(), self.bins.value()
        size = reader.source.size()
        skew = [k for k in (self.skew_provider() if self.skew_provider else []) if k is not None]
        self._report_columns = max(1, len(cols))

        def work():
            profiles = prof.profile_many([(c, reader.column_type(c)) for c in cols], top_n, bins, where)
            return write_report(
                path, f"Profile of {reader.source.display_name}", reader.source.url, profiles,
                summary=file_summary(reader.metadata, size), row_groups=row_group_infos(reader.metadata),
                where=where, version=__version__, generated=datetime.now(), skew=skew,
            )

        task = Task(work)
        task.signals.finished.connect(self._on_report_done)
        task.signals.failed.connect(self._on_failed)
        self._start(task, f"Profiling {len(cols)} columns for the report…", determinate=True)

    def cancel(self) -> None:
        if self._running and self._profiler:
            self._profiler.interrupt()

    @property
    def running(self) -> bool:
        return self._running

    def _poll_progress(self) -> None:
        p = self._profiler
        if not p or not self._running or self.progress.maximum() == 0:
            return
        if p.progress_fraction is not None:
            q = (p.progress() or 0) / 100
            self.progress.setValue(int(1000 * min(1.0, p.progress_fraction + q / self._report_columns)))
        if p.progress_text:
            self.state.setText(p.progress_text + "…")

    def _finish(self) -> None:
        self._running = False
        self._task = None
        self._progress_timer.stop()
        self.progress.hide()
        self.btn_run.setEnabled(True)
        self.btn_report.setEnabled(True)
        self.btn_cancel.setEnabled(False)

    def _on_failed(self, msg: str) -> None:
        self._finish()
        first = msg.strip().splitlines()[0] if msg.strip() else "error"
        self.state.setText("Cancelled." if "interrupt" in msg.lower() else f"Failed: {first}")
        self.status.emit(self.state.text())

    def _on_report_done(self, path: str) -> None:
        self._finish()
        self.state.setText(f"Saved the profile report to {path}")
        self.status.emit(self.state.text())
        self.reportFinished.emit(path)

    def _on_done(self, prof: ColumnProfile) -> None:
        self._finish()
        self.last_profile = prof
        scope = f" (rows matching {prof.where})" if prof.where else ""
        how = ", from footer statistics (no data read)" if prof.from_footer else ""
        self.state.setText(f"Profile of '{prof.column}'{scope}{how}")
        self.status.emit(f"Profiled '{prof.column}'")
        self._clear_results()

        warn = self.style().standardIcon(QStyle.SP_MessageBoxWarning)
        info = self.style().standardIcon(QStyle.SP_MessageBoxInformation)
        for f in sorted(prof.flags, key=lambda f: f.level != WARNING):
            prefix = "Warning: " if f.level == WARNING else "Note: "
            self.flags.addItem(QListWidgetItem(warn if f.level == WARNING else info, prefix + f.message))
        if not prof.flags:
            self.flags.addItem(QListWidgetItem(info, "No data quality issues found"))

        shown = {k: v for k, v in prof.metrics.items() if k != "Flags"}
        self.metrics.setRowCount(len(shown))
        for r, (k, v) in enumerate(shown.items()):
            self.metrics.setItem(r, 0, QTableWidgetItem(k))
            self.metrics.setItem(r, 1, QTableWidgetItem(format_metric(v)))

        h = prof.histogram
        if h is not None:
            title = HIST_TITLES[h.kind]
            if h.kind == "length" and prof.category != "text":
                title = "List length distribution"
            self.hist.set_histogram(h, prof.category, title)

        total = prof.rows
        rows = list(prof.top_values)
        other = total - sum(c for _, c in rows)
        extra = 1 if rows and other > 0 else 0
        self.top.setRowCount(len(rows) + extra)
        for r, (v, c) in enumerate(rows):
            self.top.setItem(r, 0, QTableWidgetItem(format_value(v)))
            self.top.setItem(r, 1, QTableWidgetItem(f"{c:,}"))
            self.top.setItem(r, 2, QTableWidgetItem(f"{100 * c / total:.2f}" if total else ""))
        if extra:
            r = len(rows)
            item = QTableWidgetItem("(all other values)")
            item.setForeground(self.palette().placeholderText())
            self.top.setItem(r, 0, item)
            self.top.setItem(r, 1, QTableWidgetItem(f"{other:,}"))
            self.top.setItem(r, 2, QTableWidgetItem(f"{100 * other / total:.2f}"))
        self.profileFinished.emit(prof)

    def shutdown(self) -> None:
        self.cancel()
        QThreadPool.globalInstance().waitForDone(5000)
        QApplication.processEvents()
        if self._profiler:
            self._profiler.close()
            self._profiler = None
