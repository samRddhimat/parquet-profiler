"""Table history: the snapshots (versions) of a Delta Lake or Iceberg table, with time travel."""

from __future__ import annotations

from PySide6.QtCore import Qt, Signal
from PySide6.QtGui import QFont
from PySide6.QtWidgets import (
    QDialog,
    QHBoxLayout,
    QHeaderView,
    QLabel,
    QLineEdit,
    QPushButton,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
)

from ..core.tables import DELTA, FORMAT_NAMES, TableSnapshot

HEADERS = ["Version", "Time", "Operation", "Details"]


class HistoryDialog(QDialog):
    openRequested = Signal(object)  # version / snapshot id (int) or "as of" text
    compareRequested = Signal(object)  # version / snapshot id to compare with the shown one

    def __init__(self, table: TableSnapshot, parent=None):
        super().__init__(parent)
        self.table_info = table
        fmt = FORMAT_NAMES[table.format]
        self.setWindowTitle(f"{fmt} history")
        what = "Version" if table.format == DELTA else "Snapshot id"
        hidden = f" ({table.delete_note})" if table.delete_note else ""
        info = QLabel(f"{fmt} table <b>{table.root}</b>, showing {table.label}{hidden}. "
                      "Double-click a row (or pick one and press Open) to see the table as it was then.")
        info.setWordWrap(True)
        self.table = QTableWidget(len(table.history), len(HEADERS))
        self.table.setHorizontalHeaderLabels([what] + HEADERS[1:])
        self.table.verticalHeader().hide()
        self.table.setEditTriggers(QTableWidget.NoEditTriggers)
        self.table.setSelectionBehavior(QTableWidget.SelectRows)
        self.table.setSelectionMode(QTableWidget.SingleSelection)
        self.table.horizontalHeader().setSectionResizeMode(QHeaderView.Interactive)
        self.table.horizontalHeader().setStretchLastSection(True)
        bold = QFont()
        bold.setBold(True)
        for i, s in enumerate(table.history):
            when = s.timestamp.astimezone().strftime("%Y-%m-%d %H:%M:%S") if s.timestamp else ""
            marks = []
            if s.current:
                marks.append("latest")
            if s.id == table.snapshot.id:
                marks.append("shown")
            vid = f"{s.id}" + (f"  ({', '.join(marks)})" if marks else "")
            for c, v in enumerate([vid, when, s.operation, s.summary]):
                it = QTableWidgetItem(v)
                it.setData(Qt.UserRole, s.id)
                if s.id == table.snapshot.id:
                    it.setFont(bold)
                self.table.setItem(i, c, it)
        self.table.resizeColumnsToContents()
        self.table.cellDoubleClicked.connect(lambda r, _c: self._open_row(r))

        self.as_of = QLineEdit(placeholderText="or a date/time, e.g. 2026-12-01 or 2026-12-01T09:30 (your time)")
        btn_open = QPushButton("Open")
        btn_open.setDefault(True)
        btn_open.clicked.connect(self._open)
        btn_latest = QPushButton("Open latest")
        btn_latest.clicked.connect(lambda: self._emit(None))
        self.btn_compare = QPushButton("Compare data with shown…")
        self.btn_compare.setToolTip("Row-by-row diff of the selected version against the one shown "
                                    "(added, removed and changed rows)")
        self.btn_compare.clicked.connect(self._compare)
        row = QHBoxLayout()
        row.addWidget(self.as_of, 1)
        row.addWidget(btn_open)
        row.addWidget(btn_latest)
        row.addWidget(self.btn_compare)
        lay = QVBoxLayout(self)
        lay.addWidget(info)
        lay.addWidget(self.table, 1)
        lay.addLayout(row)
        if table.schema_note:
            note = QLabel(table.schema_note)
            note.setStyleSheet("color: gray")
            lay.addWidget(note)
        self.resize(900, 460)

    def _open_row(self, row: int) -> None:
        self._emit(self.table.item(row, 0).data(Qt.UserRole))

    def _open(self) -> None:
        text = self.as_of.text().strip()
        if text:
            self._emit(text)
            return
        rows = {i.row() for i in self.table.selectedItems()}
        if rows:
            self._open_row(min(rows))

    def _compare(self) -> None:
        text = self.as_of.text().strip()
        rows = {i.row() for i in self.table.selectedItems()}
        if text:
            self.compareRequested.emit(text)
        elif rows:
            self.compareRequested.emit(self.table.item(min(rows), 0).data(Qt.UserRole))
        else:
            return
        self.accept()

    def _emit(self, value) -> None:
        self.openRequested.emit(value)
        self.accept()
