"""Partitions panel: rows, size and file count per partition, with small/oversized file flags."""

from __future__ import annotations

from PySide6.QtCore import Qt, Signal
from PySide6.QtGui import QBrush, QColor
from PySide6.QtWidgets import (
    QCheckBox,
    QDoubleSpinBox,
    QHBoxLayout,
    QHeaderView,
    QLabel,
    QSplitter,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
    QWidget,
)

from ..core.partitions import DEFAULT_LARGE_MB, DEFAULT_SMALL_MB, PartitionReport, analyze
from ..core.stats import human_bytes

FLAG_COLOR = "#d35400"
SORT_ROLE = Qt.UserRole + 2


class _Item(QTableWidgetItem):
    def __lt__(self, other):  # noqa: D105
        a, b = self.data(SORT_ROLE), other.data(SORT_ROLE)
        if a is not None and b is not None:
            return a < b
        return super().__lt__(other)


def _item(text, sort=None, right=False):
    it = _Item(text)
    if sort is not None:
        it.setData(SORT_ROLE, sort)
    if right:
        it.setTextAlignment(Qt.AlignRight | Qt.AlignVCenter)
    return it


class PartitionPanel(QWidget):
    filterRequested = Signal(str)  # SQL WHERE selecting a partition
    status = Signal(str)

    def __init__(self, parent=None):
        super().__init__(parent)
        self.reader = None
        self.report: PartitionReport | None = None
        self.small = QDoubleSpinBox(suffix=" MB", decimals=1, minimum=0.0, maximum=1_000_000.0, value=DEFAULT_SMALL_MB)
        self.small.setToolTip("Files smaller than this are flagged as small (the small-file problem)")
        self.large = QDoubleSpinBox(suffix=" MB", decimals=0, minimum=1.0, maximum=10_000_000.0, value=DEFAULT_LARGE_MB)
        self.large.setToolTip("Files bigger than this are flagged as oversized")
        self.only_flagged = QCheckBox("Only flagged")
        for w in (self.small, self.large):
            w.valueChanged.connect(lambda _: self.refresh())
        self.only_flagged.toggled.connect(lambda _: self._fill())
        bar = QHBoxLayout()
        bar.addWidget(QLabel("Small file under"))
        bar.addWidget(self.small)
        bar.addWidget(QLabel("Oversized over"))
        bar.addWidget(self.large)
        bar.addWidget(self.only_flagged)
        bar.addStretch(1)
        self.summary = QLabel("Open a folder or table to see its partitions.")
        self.summary.setWordWrap(True)
        self.table = QTableWidget(0, 0)
        self.table.verticalHeader().hide()
        self.table.setEditTriggers(QTableWidget.NoEditTriggers)
        self.table.setSelectionBehavior(QTableWidget.SelectRows)
        self.table.setSortingEnabled(True)
        self.table.horizontalHeader().setSectionResizeMode(QHeaderView.Interactive)
        self.table.horizontalHeader().setStretchLastSection(True)
        self.table.itemSelectionChanged.connect(self._show_files)
        self.table.cellDoubleClicked.connect(self._double_clicked)
        self.files = QTableWidget(0, 4)
        self.files.setHorizontalHeaderLabels(["File", "Rows", "Size", "Flag"])
        self.files.verticalHeader().hide()
        self.files.setEditTriggers(QTableWidget.NoEditTriggers)
        self.files.horizontalHeader().setStretchLastSection(True)
        split = QSplitter(Qt.Horizontal)
        split.addWidget(self.table)
        split.addWidget(self.files)
        split.setSizes([700, 400])
        lay = QVBoxLayout(self)
        lay.setContentsMargins(4, 4, 4, 4)
        lay.addLayout(bar)
        lay.addWidget(self.summary)
        lay.addWidget(split, 1)

    def set_reader(self, reader) -> None:
        self.reader = reader
        self.refresh()

    def refresh(self) -> None:
        if self.reader is None:
            self.report = None
            self.summary.setText("Open a folder or table to see its partitions.")
            self.table.setRowCount(0)
            self.files.setRowCount(0)
            return
        self.report = analyze(self.reader, self.small.value(), self.large.value())
        text = self.report.summary()
        if self.reader.source.is_dataset and self.report.keys and self._filterable_keys():
            text += " Double-click a partition to filter the table to it."
        self.summary.setText(text)
        self._fill()

    def _filterable_keys(self) -> bool:
        return all(k in self.reader.all_columns for k in self.report.keys)

    def _fill(self) -> None:
        r = self.report
        if r is None:
            return
        headers = r.keys + ["Files", "Rows", "Size", "Avg file", "Smallest", "Largest", "Flags"]
        self.table.setSortingEnabled(False)
        self.table.clear()
        self.table.setColumnCount(len(headers))
        self.table.setHorizontalHeaderLabels(headers)
        shown = [p for p in r.partitions if p.flags or not self.only_flagged.isChecked()]
        self.table.setRowCount(len(shown))
        for i, p in enumerate(shown):
            cells = [_item(p.values.get(k, "")) for k in r.keys]
            cells += [_item(f"{p.num_files:,}", p.num_files, True), _item(f"{p.rows:,}", p.rows, True),
                      _item(human_bytes(p.size), p.size, True), _item(human_bytes(int(p.avg_file)), p.avg_file, True),
                      _item(human_bytes(p.smallest), p.smallest, True), _item(human_bytes(p.largest), p.largest, True),
                      _item("; ".join(p.flags))]
            cells[0].setData(Qt.UserRole, r.partitions.index(p))
            if p.flags:
                cells[-1].setForeground(QBrush(QColor(FLAG_COLOR)))
            for c, it in enumerate(cells):
                self.table.setItem(i, c, it)
        self.table.setSortingEnabled(True)
        self.table.resizeColumnsToContents()
        self.files.setRowCount(0)

    def _selected(self):
        rows = {i.row() for i in self.table.selectedItems()}
        if not rows or self.report is None:
            return None
        idx = self.table.item(min(rows), 0).data(Qt.UserRole)
        return self.report.partitions[idx]

    def _show_files(self) -> None:
        p = self._selected()
        if p is None:
            self.files.setRowCount(0)
            return
        self.files.setRowCount(len(p.files))
        for i, f in enumerate(sorted(p.files, key=lambda f: f.path)):
            name = f.path.rsplit("/", 1)[-1]
            cells = [QTableWidgetItem(name), _item(f"{f.rows:,}", f.rows, True), _item(human_bytes(f.size), f.size, True),
                     QTableWidgetItem(f.flag)]
            cells[0].setToolTip(f.path)
            if f.flag:
                cells[3].setForeground(QBrush(QColor(FLAG_COLOR)))
            for c, it in enumerate(cells):
                self.files.setItem(i, c, it)
        self.files.resizeColumnsToContents()

    def _double_clicked(self, row: int, _col: int) -> None:
        idx = self.table.item(row, 0).data(Qt.UserRole)
        p = self.report.partitions[idx]
        where = p.where(set(self.reader.all_columns)) if self.reader else None
        if where:
            self.filterRequested.emit(where)
        else:
            self.status.emit("These partition values aren't columns of the table (e.g. Iceberg day(ts)), "
                             "so the table can't be filtered to them.")
