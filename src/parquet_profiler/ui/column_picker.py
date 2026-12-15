"""Show/hide columns. Hidden columns are not read from the file at all."""

from __future__ import annotations

from PySide6.QtCore import Qt, Signal
from PySide6.QtWidgets import (
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QListWidget,
    QListWidgetItem,
    QPushButton,
    QVBoxLayout,
    QWidget,
)


class ColumnPicker(QWidget):
    columnsChanged = Signal(list)

    def __init__(self, parent=None):
        super().__init__(parent)
        self.filter = QLineEdit(placeholderText="Filter columns…")
        self.filter.textChanged.connect(self._apply_filter)
        self.list = QListWidget()
        self.list.itemChanged.connect(self._update_count)
        self.count = QLabel()

        btn_all = QPushButton("All")
        btn_none = QPushButton("None")
        btn_invert = QPushButton("Invert")
        self.btn_apply = QPushButton("Apply")
        self.btn_apply.setDefault(True)
        btn_all.clicked.connect(lambda: self._set_all(Qt.Checked))
        btn_none.clicked.connect(lambda: self._set_all(Qt.Unchecked))
        btn_invert.clicked.connect(self._invert)
        self.btn_apply.clicked.connect(self.apply)

        row = QHBoxLayout()
        for b in (btn_all, btn_none, btn_invert):
            row.addWidget(b)
        row.addStretch(1)
        row.addWidget(self.btn_apply)

        lay = QVBoxLayout(self)
        lay.setContentsMargins(4, 4, 4, 4)
        lay.addWidget(self.filter)
        lay.addWidget(self.list, 1)
        lay.addWidget(self.count)
        lay.addLayout(row)

    def set_columns(self, all_columns: list[str], types: dict[str, str], selected: list[str]) -> None:
        self.list.blockSignals(True)
        self.list.clear()
        sel = set(selected)
        for name in all_columns:
            it = QListWidgetItem(f"{name}")
            it.setData(Qt.UserRole, name)
            it.setToolTip(types.get(name, ""))
            it.setFlags(it.flags() | Qt.ItemIsUserCheckable)
            it.setCheckState(Qt.Checked if name in sel else Qt.Unchecked)
            self.list.addItem(it)
        self.list.blockSignals(False)
        self._apply_filter(self.filter.text())
        self._update_count()

    def selected(self) -> list[str]:
        return [
            self.list.item(i).data(Qt.UserRole)
            for i in range(self.list.count())
            if self.list.item(i).checkState() == Qt.Checked
        ]

    def apply(self) -> None:
        cols = self.selected()
        if cols:
            self.columnsChanged.emit(cols)
        else:
            self.count.setText("Select at least one column")

    def _visible_items(self):
        return [self.list.item(i) for i in range(self.list.count()) if not self.list.item(i).isHidden()]

    def _set_all(self, state) -> None:
        for it in self._visible_items():
            it.setCheckState(state)

    def _invert(self) -> None:
        for it in self._visible_items():
            it.setCheckState(Qt.Unchecked if it.checkState() == Qt.Checked else Qt.Checked)

    def _apply_filter(self, text: str) -> None:
        t = text.lower()
        for i in range(self.list.count()):
            it = self.list.item(i)
            it.setHidden(bool(t) and t not in it.text().lower())

    def _update_count(self, *_):
        self.count.setText(f"{len(self.selected())} of {self.list.count()} columns selected")
