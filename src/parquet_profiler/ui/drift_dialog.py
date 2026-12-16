"""Schema drift report: which file of a folder changed the schema, and whether the change is safe."""

from __future__ import annotations

from PySide6.QtCore import Qt, QThreadPool
from PySide6.QtGui import QBrush, QColor, QGuiApplication
from PySide6.QtWidgets import (
    QCheckBox,
    QComboBox,
    QDialog,
    QFileDialog,
    QHBoxLayout,
    QHeaderView,
    QLabel,
    QLineEdit,
    QPushButton,
    QSplitter,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
)

from ..core.connections import ConnectionStore
from ..core.drift import BREAKING, ORDER_MTIME, ORDER_PATH, DriftReport, analyze, format_text, scan
from .open_dialog import NO_CONNECTION
from .workers import Task

VERDICT_COLORS = {BREAKING: "#c0392b", "safe": "#27ae60"}
CHANGE_HEADERS = ["Verdict", "Change", "Column", "Before", "After", "Introduced by file", "Modified", "Why"]
VERSION_HEADERS = ["Version", "Files", "Columns", "First file", "Last file"]


def _when(d) -> str:
    return d.astimezone().strftime("%Y-%m-%d %H:%M") if d else ""


class DriftDialog(QDialog):
    def __init__(self, parent=None, store: ConnectionStore | None = None, url: str = "",
                 connection: str | None = None, report: DriftReport | None = None):
        super().__init__(parent)
        self.setWindowTitle("Schema drift report")
        self.store = store
        self.report: DriftReport | None = None
        self._task: Task | None = None

        self.path = QLineEdit(url, placeholderText="folder or glob: /data/sales, s3://lake/sales/, gs://…/*.parquet")
        btn_folder = QPushButton("Folder…")
        btn_folder.clicked.connect(self._browse)
        self.connection = QComboBox()
        self.connection.addItem(NO_CONNECTION, None)
        for name in (store.names() if store else []):
            self.connection.addItem(name, name)
        if connection:
            self.connection.setCurrentIndex(max(0, self.connection.findData(connection)))
        top = QHBoxLayout()
        top.addWidget(QLabel("Folder"))
        top.addWidget(self.path, 1)
        top.addWidget(btn_folder)
        top.addWidget(self.connection)

        self.order = QComboBox()
        self.order.addItem("Order files by path", ORDER_PATH)
        self.order.addItem("Order files by modified time", ORDER_MTIME)
        self.order.currentIndexChanged.connect(self._reorder)
        self.btn_scan = QPushButton("Scan footers")
        self.btn_scan.setDefault(True)
        self.btn_scan.clicked.connect(self.run)
        self.only_breaking = QCheckBox("Only breaking changes")
        self.only_breaking.toggled.connect(self._fill)
        btn_copy = QPushButton("Copy as text")
        btn_copy.clicked.connect(self._copy)
        bar = QHBoxLayout()
        bar.addWidget(self.btn_scan)
        bar.addWidget(self.order)
        bar.addWidget(self.only_breaking)
        bar.addStretch(1)
        bar.addWidget(btn_copy)

        self.summary = QLabel("Reads only each file's footer, never the data.")
        self.summary.setWordWrap(True)
        self.changes = self._table(CHANGE_HEADERS)
        self.versions = self._table(VERSION_HEADERS)
        split = QSplitter(Qt.Vertical)
        split.addWidget(self.changes)
        split.addWidget(self.versions)
        split.setSizes([380, 140])

        lay = QVBoxLayout(self)
        lay.addLayout(top)
        lay.addLayout(bar)
        lay.addWidget(self.summary)
        lay.addWidget(split, 1)
        self.resize(1150, 640)
        if report is not None:
            self.show_report(report)

    @staticmethod
    def _table(headers):
        t = QTableWidget(0, len(headers))
        t.setHorizontalHeaderLabels(headers)
        t.verticalHeader().hide()
        t.setEditTriggers(QTableWidget.NoEditTriggers)
        t.setSelectionBehavior(QTableWidget.SelectRows)
        t.horizontalHeader().setSectionResizeMode(QHeaderView.Interactive)
        t.horizontalHeader().setStretchLastSection(True)
        return t

    def _browse(self) -> None:
        path = QFileDialog.getExistingDirectory(self, "Choose a folder of Parquet files", self.path.text())
        if path:
            self.path.setText(path)

    def run(self) -> None:
        url = self.path.text().strip()
        if not url:
            self.summary.setText("Choose a folder or type a glob.")
            return
        name = self.connection.currentData()
        try:
            opts = self.store.storage_options(name) if (name and self.store) else {}
        except Exception as exc:  # noqa: BLE001
            self.summary.setText(f"✗ {exc}")
            return
        self.btn_scan.setEnabled(False)
        self.summary.setText("Reading footers…")
        self._task = Task(scan, url, opts, self.order.currentData())
        self._task.signals.finished.connect(self.show_report)
        self._task.signals.failed.connect(self._failed)
        QThreadPool.globalInstance().start(self._task)

    def _reorder(self) -> None:
        """New order for the files already read: no need to read the footers again."""
        if self.report is not None:
            self.show_report(analyze(self.report.files, self.report.root, self.order.currentData()))

    def _failed(self, msg: str) -> None:
        self.btn_scan.setEnabled(True)
        first = msg.strip().splitlines()[0] if msg.strip() else "error"
        self.summary.setText(f"✗ {first}")

    def show_report(self, report: DriftReport) -> None:
        self.btn_scan.setEnabled(True)
        self.report = report
        self.order.blockSignals(True)
        self.order.setCurrentIndex(max(0, self.order.findData(report.order)))
        self.order.blockSignals(False)
        text = report.summary()
        if report.breaking:
            text = "⚠ " + text
        if report.order == ORDER_MTIME and any(f.mtime is None for f in report.files):
            text += " Some files report no modified time; they are listed last."
        self.summary.setText(text)
        self._fill()

    def _fill(self) -> None:
        r = self.report
        if r is None:
            return
        shown = r.breaking if self.only_breaking.isChecked() else r.changes
        self.changes.setRowCount(len(shown))
        for i, c in enumerate(shown):
            vals = [c.verdict, c.kind, c.column, c.before, c.after, c.path, _when(c.mtime), c.detail]
            for col, v in enumerate(vals):
                item = QTableWidgetItem(v)
                if col == 0:
                    item.setForeground(QBrush(QColor(VERDICT_COLORS.get(c.verdict, "#000"))))
                if col == 5:
                    item.setToolTip(f"{c.path}\nprevious file: {c.previous_path}")
                self.changes.setItem(i, col, item)
        self.changes.resizeColumnsToContents()
        self.versions.setRowCount(r.num_versions)
        for i, (sch, idx) in enumerate(r.versions):
            vals = [f"v{i + 1}", f"{len(idx):,}", str(len(sch)), r.files[idx[0]].path, r.files[idx[-1]].path]
            for col, v in enumerate(vals):
                item = QTableWidgetItem(v)
                if col == 2:
                    item.setToolTip(", ".join(f"{f.name}: {f.type}" for f in sch))
                self.versions.setItem(i, col, item)
        self.versions.resizeColumnsToContents()

    def as_text(self) -> str:
        return format_text(self.report, self.only_breaking.isChecked()) if self.report else ""

    def _copy(self) -> None:
        if self.report:
            QGuiApplication.clipboard().setText(self.as_text())
