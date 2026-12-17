"""Personal data panel: columns that look like emails, phone numbers, Aadhaar, PAN and similar."""

from __future__ import annotations

from PySide6.QtCore import Qt, QThreadPool, Signal
from PySide6.QtGui import QBrush, QColor, QGuiApplication
from PySide6.QtWidgets import (
    QCheckBox,
    QHBoxLayout,
    QHeaderView,
    QLabel,
    QPushButton,
    QSpinBox,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
    QWidget,
)

from ..core.pii import HIGH, LOW, MEDIUM, SAMPLE_ROWS, Finding, PiiReport, format_text, scan
from .workers import Task

LEVEL_COLORS = {HIGH: "#c0392b", MEDIUM: "#d35400", LOW: "#7f8c8d"}
HEADERS = ["Confidence", "Column", "Looks like", "Matching values", "Found by", "Examples (masked)"]


class PiiPanel(QWidget):
    filterRequested = Signal(str)
    status = Signal(str)

    def __init__(self, parent=None):
        super().__init__(parent)
        self.reader = None
        self.report: PiiReport | None = None
        self._task = None
        self._run_id = 0
        self.btn_scan = QPushButton("Scan")
        self.btn_scan.setToolTip("Check a sample of rows for personal data")
        self.btn_scan.setEnabled(False)
        self.btn_scan.clicked.connect(self.run)
        self.rows = QSpinBox(minimum=100, maximum=1_000_000, singleStep=10_000, value=SAMPLE_ROWS)
        self.rows.setSuffix(" rows")
        self.rows.setToolTip("How many rows to check, taken from row groups spread over the whole data")
        self.show_low = QCheckBox("Show column-name-only hints")
        self.show_low.setChecked(True)
        self.show_low.toggled.connect(lambda _: self._fill())
        self.btn_copy = QPushButton("Copy as text")
        self.btn_copy.setEnabled(False)
        self.btn_copy.clicked.connect(self._copy)
        bar = QHBoxLayout()
        bar.addWidget(self.btn_scan)
        bar.addWidget(QLabel("Sample"))
        bar.addWidget(self.rows)
        bar.addWidget(self.show_low)
        bar.addStretch(1)
        bar.addWidget(self.btn_copy)
        self.summary = QLabel("Open a file, folder or table, then press Scan.")
        self.summary.setWordWrap(True)
        self.table = QTableWidget(0, len(HEADERS))
        self.table.setHorizontalHeaderLabels(HEADERS)
        self.table.verticalHeader().hide()
        self.table.setEditTriggers(QTableWidget.NoEditTriggers)
        self.table.setSelectionBehavior(QTableWidget.SelectRows)
        self.table.horizontalHeader().setSectionResizeMode(QHeaderView.Interactive)
        self.table.horizontalHeader().setStretchLastSection(True)
        self.table.cellDoubleClicked.connect(self._double_clicked)
        lay = QVBoxLayout(self)
        lay.setContentsMargins(4, 4, 4, 4)
        lay.addLayout(bar)
        lay.addWidget(self.summary)
        lay.addWidget(self.table, 1)

    @property
    def running(self) -> bool:
        return self._task is not None

    def set_reader(self, reader) -> None:
        self._run_id += 1  # drop a scan still running for the previous file
        self._task = None
        self.reader = reader
        self.report = None
        self.table.setRowCount(0)
        self.btn_scan.setEnabled(reader is not None)
        self.btn_copy.setEnabled(False)
        self.summary.setText("Press Scan to check a sample of rows for personal data."
                             if reader is not None else "Open a file, folder or table, then press Scan.")

    def shutdown(self) -> None:
        self._run_id += 1
        if self._task is not None:
            QThreadPool.globalInstance().waitForDone(5000)
        self._task = None

    def run(self) -> None:
        if self.reader is None or self.running:
            return
        self._run_id += 1
        run_id = self._run_id
        reader, n = self.reader, self.rows.value()
        self.btn_scan.setEnabled(False)
        self.summary.setText(f"Checking up to {n:,} rows…")
        self._task = Task(lambda: scan(reader, n))
        self._task.signals.finished.connect(lambda rep, i=run_id: self._done(i, rep))
        self._task.signals.failed.connect(lambda msg, i=run_id: self._failed(i, msg))
        QThreadPool.globalInstance().start(self._task)

    def _done(self, run_id: int, report: PiiReport) -> None:
        if run_id != self._run_id:
            return
        self._task = None
        self.btn_scan.setEnabled(self.reader is not None)
        self.report = report
        text = report.summary()
        if any(f.filter_sql() for f in report.findings):
            text += " Double-click a finding to show the matching rows."
        self.summary.setText(("✓ " if not report.findings else "⚠ ") + text)
        self.status.emit(report.summary())
        self.btn_copy.setEnabled(True)
        self._fill()

    def _failed(self, run_id: int, msg: str) -> None:
        if run_id != self._run_id:
            return
        self._task = None
        self.btn_scan.setEnabled(self.reader is not None)
        first = msg.strip().splitlines()[0] if msg.strip() else "error"
        self.summary.setText(f"✗ {first}")

    def shown(self) -> list[Finding]:
        if self.report is None:
            return []
        return [f for f in self.report.findings if self.show_low.isChecked() or f.level != LOW]

    def _fill(self) -> None:
        shown = self.shown()
        self.table.setRowCount(len(shown))
        for i, f in enumerate(shown):
            share = f"{f.share:.0%} of {f.checked:,}" if f.by_values else "–"
            vals = [f.level, f.column, f.label, share, f.how, ", ".join(f.examples)]
            for c, v in enumerate(vals):
                it = QTableWidgetItem(v)
                if c == 0:
                    it.setForeground(QBrush(QColor(LEVEL_COLORS[f.level])))
                it.setData(Qt.UserRole, i)
                self.table.setItem(i, c, it)
        self.table.resizeColumnsToContents()

    def _double_clicked(self, row: int, _col: int) -> None:
        shown = self.shown()
        if 0 <= row < len(shown):
            sql = shown[row].filter_sql()
            if sql and self.reader is not None and shown[row].column in self.reader.all_columns:
                self.filterRequested.emit(sql)
                self.status.emit(f"Showing rows where {shown[row].column} looks like a {shown[row].label.lower()}")

    def _copy(self) -> None:
        if self.report is not None:
            QGuiApplication.clipboard().setText(format_text(self.report))
