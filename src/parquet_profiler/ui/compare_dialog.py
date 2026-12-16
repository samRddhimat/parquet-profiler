"""Compare the schemas of two Parquet files, folders or globs (footers only)."""

from __future__ import annotations

from PySide6.QtCore import QThreadPool
from PySide6.QtGui import QBrush, QColor, QGuiApplication
from PySide6.QtWidgets import (
    QCheckBox,
    QComboBox,
    QDialog,
    QFileDialog,
    QGridLayout,
    QHBoxLayout,
    QHeaderView,
    QLabel,
    QLineEdit,
    QPushButton,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
)

from ..core.connections import ConnectionStore, merge_options
from ..core.schema_diff import (
    MOVED, NULLABILITY, ONLY_A, ONLY_B, SAME, TYPE_CHANGED, FieldDiff, compare_schemas, format_text, load_schema,
    summarize,
)
from .open_dialog import NO_CONNECTION
from .workers import Task

STATUS_COLORS = {
    TYPE_CHANGED: "#c0392b",
    ONLY_A: "#d35400",
    ONLY_B: "#2e86c1",
    NULLABILITY: "#8e44ad",
    MOVED: "#7f8c8d",
    SAME: None,
}
HEADERS = ["Field", "Status", "Type in A", "Type in B", "Nullable A", "Nullable B", "Note"]


def _yn(v):
    return "" if v is None else ("yes" if v else "no")


class CompareSchemasDialog(QDialog):
    def __init__(self, parent=None, store: ConnectionStore | None = None,
                 a: tuple[str, str | None] | None = None, b: tuple[str, str | None] | None = None):
        super().__init__(parent)
        self.setWindowTitle("Compare schemas")
        self.store = store
        self.rows: list[FieldDiff] = []
        self._task: Task | None = None

        grid = QGridLayout()
        self.paths: dict[str, QLineEdit] = {}
        self.conns: dict[str, QComboBox] = {}
        for r, side in enumerate(("A", "B")):
            edit = QLineEdit(placeholderText="file, folder, glob or URL (s3://…, gs://…)")
            combo = QComboBox()
            combo.addItem(NO_CONNECTION, None)
            for name in (store.names() if store else []):
                combo.addItem(name, name)
            bf = QPushButton("File…")
            bf.clicked.connect(lambda _=False, e=edit: self._browse(e, False))
            bd = QPushButton("Folder…")
            bd.clicked.connect(lambda _=False, e=edit: self._browse(e, True))
            grid.addWidget(QLabel(side), r, 0)
            grid.addWidget(edit, r, 1)
            grid.addWidget(bf, r, 2)
            grid.addWidget(bd, r, 3)
            grid.addWidget(combo, r, 4)
            self.paths[side], self.conns[side] = edit, combo
        grid.setColumnStretch(1, 1)
        for side, val in (("A", a), ("B", b)):
            if val:
                self.set_side(side, *val)

        self.btn_compare = QPushButton("Compare")
        self.btn_compare.setDefault(True)
        self.btn_compare.clicked.connect(self.compare)
        self.only_diffs = QCheckBox("Only differences")
        self.only_diffs.toggled.connect(self._fill)
        self.ignore_order = QCheckBox("Ignore column order")
        self.ignore_order.setChecked(True)
        self.ignore_order.toggled.connect(lambda _: self._recompare())
        self.btn_copy = QPushButton("Copy as text")
        self.btn_copy.clicked.connect(self._copy)
        bar = QHBoxLayout()
        bar.addWidget(self.btn_compare)
        bar.addWidget(self.only_diffs)
        bar.addWidget(self.ignore_order)
        bar.addStretch(1)
        bar.addWidget(self.btn_copy)

        self.summary = QLabel()
        self.summary.setWordWrap(True)
        self.table = QTableWidget(0, len(HEADERS))
        self.table.setHorizontalHeaderLabels(HEADERS)
        self.table.verticalHeader().hide()
        self.table.setEditTriggers(QTableWidget.NoEditTriggers)
        self.table.horizontalHeader().setSectionResizeMode(QHeaderView.Interactive)
        self.table.horizontalHeader().setStretchLastSection(True)

        lay = QVBoxLayout(self)
        lay.addLayout(grid)
        lay.addLayout(bar)
        lay.addWidget(self.summary)
        lay.addWidget(self.table, 1)
        self.resize(980, 600)
        self._schemas = None

    def set_side(self, side: str, path: str, connection: str | None = None) -> None:
        self.paths[side].setText(path)
        i = self.conns[side].findData(connection) if connection else 0
        self.conns[side].setCurrentIndex(max(0, i))

    def _browse(self, edit: QLineEdit, folder: bool) -> None:
        if folder:
            path = QFileDialog.getExistingDirectory(self, "Choose a dataset folder", edit.text())
        else:
            path, _ = QFileDialog.getOpenFileName(self, "Choose a Parquet file", edit.text(),
                                                  "Parquet (*.parquet *.parq *.pq);;All files (*)")
        if path:
            edit.setText(path)

    def _options(self, side: str) -> dict:
        name = self.conns[side].currentData()
        return merge_options(self.store.storage_options(name), {}) if (name and self.store) else {}

    def compare(self) -> None:
        a, b = self.paths["A"].text().strip(), self.paths["B"].text().strip()
        if not a or not b:
            self.summary.setText("Choose two files or folders.")
            return
        try:
            oa, ob = self._options("A"), self._options("B")
        except Exception as exc:  # noqa: BLE001
            self.summary.setText(f"✗ {exc}")
            return
        self.btn_compare.setEnabled(False)
        self.summary.setText("Reading footers…")
        self._task = Task(lambda: (load_schema(a, oa), load_schema(b, ob)))
        self._task.signals.finished.connect(self._loaded)
        self._task.signals.failed.connect(self._failed)
        QThreadPool.globalInstance().start(self._task)

    def _failed(self, msg: str) -> None:
        self.btn_compare.setEnabled(True)
        first = msg.strip().splitlines()[0] if msg.strip() else "error"
        self.summary.setText(f"✗ {first}")

    def _loaded(self, schemas) -> None:
        self.btn_compare.setEnabled(True)
        self._schemas = schemas
        self._recompare()

    def _recompare(self) -> None:
        if not self._schemas:
            return
        self.rows = compare_schemas(*self._schemas, ignore_order=self.ignore_order.isChecked())
        self.summary.setText(summarize(self.rows))
        self._fill()

    def _fill(self) -> None:
        shown = [r for r in self.rows if r.differs] if self.only_diffs.isChecked() else self.rows
        self.table.setRowCount(len(shown))
        for i, r in enumerate(shown):
            vals = [r.path, r.status, r.type_a, r.type_b, _yn(r.nullable_a), _yn(r.nullable_b), r.note]
            color = STATUS_COLORS.get(r.status)
            for c, v in enumerate(vals):
                item = QTableWidgetItem(v)
                if color and c in (1, 2, 3):
                    item.setForeground(QBrush(QColor(color)))
                self.table.setItem(i, c, item)
        self.table.resizeColumnsToContents()

    def as_text(self) -> str:
        return format_text(self.rows, self.paths["A"].text(), self.paths["B"].text(), self.only_diffs.isChecked())

    def _copy(self) -> None:
        if self.rows:
            QGuiApplication.clipboard().setText(self.as_text())
