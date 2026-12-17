"""Compare data: two files, folders or table versions, row by row on key columns."""

from __future__ import annotations

from PySide6.QtCore import QThreadPool
from PySide6.QtGui import QBrush, QColor, QGuiApplication
from PySide6.QtWidgets import (
    QComboBox,
    QDialog,
    QDoubleSpinBox,
    QFileDialog,
    QGridLayout,
    QHBoxLayout,
    QHeaderView,
    QLabel,
    QLineEdit,
    QPushButton,
    QTableWidget,
    QTableWidgetItem,
    QTabWidget,
    QVBoxLayout,
)

from ..core.connections import ConnectionStore, merge_options
from ..core.data_diff import DataDiff, format_text, run_diff
from .open_dialog import NO_CONNECTION
from .workers import Task

OLD_COLOR = "#c0392b"
NEW_COLOR = "#27ae60"


def _text(v) -> str:
    return "null" if v is None else str(v)


def _split(text: str) -> list[str]:
    return [p.strip() for p in text.split(",") if p.strip()]


class DataDiffDialog(QDialog):
    def __init__(self, parent=None, store: ConnectionStore | None = None,
                 a: tuple | None = None, b: tuple | None = None, keys: list[str] | None = None,
                 memory_limit: str = "512MB"):
        """``a`` / ``b``: (path, connection name, as_of)."""
        super().__init__(parent)
        self.setWindowTitle("Compare data")
        self.store = store
        self.memory_limit = memory_limit
        self.diff: DataDiff | None = None
        self._runner = None
        self._task: Task | None = None
        self._run_id = 0

        grid = QGridLayout()
        self.paths: dict[str, QLineEdit] = {}
        self.conns: dict[str, QComboBox] = {}
        self.versions: dict[str, QLineEdit] = {}
        for r, side in enumerate(("A", "B")):
            edit = QLineEdit(placeholderText="file, folder, glob, table or URL (s3://…)")
            combo = QComboBox()
            combo.addItem(NO_CONNECTION, None)
            for name in (store.names() if store else []):
                combo.addItem(name, name)
            ver = QLineEdit(placeholderText="table version / time")
            ver.setToolTip("Delta Lake / Iceberg only: version, snapshot id or a time such as 2026-12-01T09:00. "
                           "Empty means the latest.")
            ver.setMaximumWidth(170)
            bf = QPushButton("File…")
            bf.clicked.connect(lambda _=False, e=edit: self._browse(e, False))
            bd = QPushButton("Folder…")
            bd.clicked.connect(lambda _=False, e=edit: self._browse(e, True))
            grid.addWidget(QLabel(side), r, 0)
            grid.addWidget(edit, r, 1)
            grid.addWidget(bf, r, 2)
            grid.addWidget(bd, r, 3)
            grid.addWidget(ver, r, 4)
            grid.addWidget(combo, r, 5)
            self.paths[side], self.conns[side], self.versions[side] = edit, combo, ver
        grid.setColumnStretch(1, 1)
        for side, val in (("A", a), ("B", b)):
            if val:
                self.set_side(side, *val)

        self.keys = QLineEdit(", ".join(keys or []), placeholderText="e.g. id   or   order_id, line_no")
        self.keys.setToolTip("Column(s) that identify a row on both sides, separated by commas")
        self.ignore = QLineEdit(placeholderText="e.g. updated_at, load_ts")
        self.ignore.setToolTip("Columns not to compare (timestamps that always change, for example)")
        self.tolerance = QDoubleSpinBox(decimals=6, minimum=0.0, maximum=1e12, value=0.0)
        self.tolerance.setToolTip("Numbers that differ by no more than this count as equal (0 = exact)")
        opts = QHBoxLayout()
        opts.addWidget(QLabel("Key columns"))
        opts.addWidget(self.keys, 2)
        opts.addWidget(QLabel("Ignore"))
        opts.addWidget(self.ignore, 1)
        opts.addWidget(QLabel("Tolerance"))
        opts.addWidget(self.tolerance)

        self.btn_compare = QPushButton("Compare")
        self.btn_compare.setDefault(True)
        self.btn_compare.clicked.connect(self.compare)
        self.btn_cancel = QPushButton("Cancel")
        self.btn_cancel.setEnabled(False)
        self.btn_cancel.clicked.connect(self.cancel)
        self.btn_export = QPushButton("Export differences…")
        self.btn_export.setToolTip("Save every difference (not only the rows shown) as Parquet or CSV")
        self.btn_export.setEnabled(False)
        self.btn_export.clicked.connect(self._export)
        self.btn_copy = QPushButton("Copy as text")
        self.btn_copy.setEnabled(False)
        self.btn_copy.clicked.connect(self._copy)
        bar = QHBoxLayout()
        bar.addWidget(self.btn_compare)
        bar.addWidget(self.btn_cancel)
        bar.addStretch(1)
        bar.addWidget(self.btn_export)
        bar.addWidget(self.btn_copy)

        self.summary = QLabel("Choose two sides and the key column(s), then press Compare.")
        self.summary.setWordWrap(True)
        self.tabs = QTabWidget()
        self.columns_table = self._table(["Column", "Rows changed"])
        self.changed_table = self._table(["Key", "Column", "A", "B"])
        self.added_table = self._table([])
        self.removed_table = self._table([])
        self.tabs.addTab(self.changed_table, "Changed")
        self.tabs.addTab(self.added_table, "Added")
        self.tabs.addTab(self.removed_table, "Removed")
        self.tabs.addTab(self.columns_table, "Columns")

        lay = QVBoxLayout(self)
        lay.addLayout(grid)
        lay.addLayout(opts)
        lay.addLayout(bar)
        lay.addWidget(self.summary)
        lay.addWidget(self.tabs, 1)
        self.resize(1050, 650)

    @staticmethod
    def _table(headers) -> QTableWidget:
        t = QTableWidget(0, len(headers))
        t.setHorizontalHeaderLabels(headers)
        t.verticalHeader().hide()
        t.setEditTriggers(QTableWidget.NoEditTriggers)
        t.horizontalHeader().setSectionResizeMode(QHeaderView.Interactive)
        t.horizontalHeader().setStretchLastSection(True)
        return t

    def set_side(self, side: str, path: str, connection: str | None = None, as_of=None) -> None:
        self.paths[side].setText(path)
        i = self.conns[side].findData(connection) if connection else 0
        self.conns[side].setCurrentIndex(max(0, i))
        self.versions[side].setText("" if as_of is None else str(as_of))

    def _browse(self, edit: QLineEdit, folder: bool) -> None:
        if folder:
            path = QFileDialog.getExistingDirectory(self, "Choose a folder or table", edit.text())
        else:
            path, _ = QFileDialog.getOpenFileName(self, "Choose a Parquet file", edit.text(),
                                                  "Parquet (*.parquet *.parq *.pq);;All files (*)")
        if path:
            edit.setText(path)

    def _options(self, side: str) -> dict:
        name = self.conns[side].currentData()
        return merge_options(self.store.storage_options(name), {}) if (name and self.store) else {}

    # ---------------------------------------------------------------- running
    @property
    def running(self) -> bool:
        return self._task is not None

    def compare(self) -> None:
        if self.running:
            return
        a, b = self.paths["A"].text().strip(), self.paths["B"].text().strip()
        if not a or not b:
            self.summary.setText("Choose two files, folders or tables.")
            return
        keys = _split(self.keys.text())
        if not keys:
            self.summary.setText("Type the key column(s) that identify a row, e.g. id.")
            return
        try:
            oa, ob = self._options("A"), self._options("B")
        except Exception as exc:  # noqa: BLE001
            self.summary.setText(f"✗ {exc}")
            return
        va = self.versions["A"].text().strip() or None
        vb = self.versions["B"].text().strip() or None
        self._close_diff()
        self._run_id += 1
        run_id = self._run_id
        self.btn_compare.setEnabled(False)
        self.btn_cancel.setEnabled(True)
        self.summary.setText("Comparing… (both sides are read once; only the differences are kept)")
        ignore, tol, mem = _split(self.ignore.text()), self.tolerance.value(), self.memory_limit

        def work():
            return run_diff(a, b, keys, oa, ob, va, vb, ignore=ignore, tolerance=tol, memory_limit=mem,
                            on_runner=lambda r: setattr(self, "_runner", r))

        self._task = Task(work)
        self._task.signals.finished.connect(lambda d, i=run_id: self._done(i, d))
        self._task.signals.failed.connect(lambda msg, i=run_id: self._failed(i, msg))
        QThreadPool.globalInstance().start(self._task)

    def cancel(self) -> None:
        if self._runner is not None and self.running:
            self._runner.interrupt()
        if self.running:
            self._run_id += 1
            QThreadPool.globalInstance().waitForDone(5000)
            if self._runner is not None:
                self._runner.close()
            self._finish()
            self.summary.setText("Cancelled.")

    def _finish(self) -> None:
        self._task = None
        self._runner = None
        self.btn_compare.setEnabled(True)
        self.btn_cancel.setEnabled(False)

    def _done(self, run_id: int, diff: DataDiff) -> None:
        if run_id != self._run_id:
            diff.close()
            return
        self._finish()
        self.diff = diff
        self.summary.setText(("✓ " if diff.same else "") + diff.summary() + self._notes(diff))
        self.btn_export.setEnabled(not diff.same)
        self.btn_copy.setEnabled(True)
        self._fill()

    def _failed(self, run_id: int, msg: str) -> None:
        if run_id != self._run_id:
            return
        self._finish()
        first = msg.strip().splitlines()[0] if msg.strip() else "error"
        self.summary.setText(f"✗ {first}")

    @staticmethod
    def _notes(d: DataDiff) -> str:
        bits = []
        if d.only_a:
            bits.append(f"only in A: {', '.join(d.only_a)}")
        if d.only_b:
            bits.append(f"only in B: {', '.join(d.only_b)}")
        if not bits:
            return ""
        return " Columns not compared (" + "; ".join(bits) + ")."

    # ---------------------------------------------------------------- showing
    def _fill(self) -> None:
        d = self.diff
        if d is None:
            return
        green, red = QBrush(QColor(NEW_COLOR)), QBrush(QColor(OLD_COLOR))
        t = self.columns_table
        t.setRowCount(len(d.column_changes))
        for i, (c, n) in enumerate(d.column_changes.items()):
            t.setItem(i, 0, QTableWidgetItem(c))
            t.setItem(i, 1, QTableWidgetItem(f"{n:,}"))
        rows = [(row.key, c, va, vb) for row in d.changed_rows for c, (va, vb) in row.changes.items()]
        t = self.changed_table
        t.setRowCount(len(rows))
        for i, (key, c, va, vb) in enumerate(rows):
            items = [", ".join(f"{k}={_text(v)}" for k, v in key.items()), c, _text(va), _text(vb)]
            for j, v in enumerate(items):
                it = QTableWidgetItem(v)
                if j == 2:
                    it.setForeground(red)
                elif j == 3:
                    it.setForeground(green)
                t.setItem(i, j, it)
        for t, data in ((self.added_table, d.added_rows), (self.removed_table, d.removed_rows)):
            headers = d.keys + d.compared
            t.setColumnCount(len(headers))
            t.setHorizontalHeaderLabels(headers)
            t.setRowCount(len(data))
            for i, r in enumerate(data):
                for j, h in enumerate(headers):
                    t.setItem(i, j, QTableWidgetItem(_text(r.get(h))))
        self.tabs.setTabText(0, f"Changed ({d.changed:,})")
        self.tabs.setTabText(1, f"Added ({d.added:,})")
        self.tabs.setTabText(2, f"Removed ({d.removed:,})")
        self.tabs.setTabText(3, f"Columns ({len(d.column_changes)})")
        for t in (self.columns_table, self.changed_table, self.added_table, self.removed_table):
            t.resizeColumnsToContents()
        if d.changed > len(d.changed_rows) or d.added > len(d.added_rows) or d.removed > len(d.removed_rows):
            self.summary.setText(self.summary.text() + f" Showing the first {d.limit:,} of each; "
                                 "Export differences saves them all.")

    def as_text(self) -> str:
        return format_text(self.diff) if self.diff is not None else ""

    def _copy(self) -> None:
        if self.diff is not None:
            QGuiApplication.clipboard().setText(self.as_text())

    def _export(self) -> None:
        if self.diff is None:
            return
        path, _ = QFileDialog.getSaveFileName(self, "Export differences", "differences.parquet",
                                              "Parquet (*.parquet);;CSV (*.csv)")
        if path:
            self.export_to(path)

    def export_to(self, path: str) -> None:
        try:
            out = self.diff.export(path)
        except Exception as exc:  # noqa: BLE001
            self.summary.setText(f"✗ Export failed: {exc}")
            return
        self.summary.setText(f"Saved every difference to {out}.")

    def _close_diff(self) -> None:
        if self.diff is not None:
            self.diff.close()
            self.diff = None

    def done(self, r: int) -> None:  # noqa: D102 - Qt API: called on close/accept/reject
        self.cancel()
        self._close_diff()
        super().done(r)

    def closeEvent(self, event) -> None:  # noqa: N802
        self.cancel()
        self._close_diff()
        super().closeEvent(event)
