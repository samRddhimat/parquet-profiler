"""Bar above the table: SQL WHERE filter, sort summary, export, progress and the type legend."""

from __future__ import annotations

from PySide6.QtCore import Qt, Signal
from PySide6.QtGui import QAction
from PySide6.QtWidgets import (
    QCompleter,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QMenu,
    QProgressBar,
    QPushButton,
    QToolButton,
    QVBoxLayout,
    QWidget,
)

from .type_colors import TypeLegend

FILTER_HELP = (
    "SQL WHERE condition, run by DuckDB over the Parquet file. Examples:\n"
    "  amount > 100 AND category = 'books'\n"
    "  customer LIKE 'cust_1%'\n"
    "  created_at >= '2024-06-01' AND is_member\n"
    "  amount IS NULL\n"
    "  list_contains(tags, 'sale')\n"
    "  address.city IN ('Chennai', 'Pune')\n"
    "Quote column names with spaces or capitals in double quotes: \"My Column\" > 3.\n"
    "Press Enter to apply, Esc to clear. Click a column header to sort (Shift+click adds a sort key)."
)


class FilterBar(QWidget):
    applyRequested = Signal(str)  # WHERE text (may be empty)
    clearRequested = Signal()
    cancelRequested = Signal()
    exportRequested = Signal(str)  # "csv" or "parquet"

    def __init__(self, parent=None):
        super().__init__(parent)
        self.edit = QLineEdit()
        self.edit.setPlaceholderText("Filter (SQL WHERE), e.g.  amount > 100 AND category = 'books'")
        self.edit.setToolTip(FILTER_HELP)
        self.edit.setClearButtonEnabled(True)
        self.edit.returnPressed.connect(self._apply)
        self._history: list[str] = []
        self._completer = QCompleter(self._history, self)
        self._completer.setCaseSensitivity(Qt.CaseInsensitive)
        self._completer.setFilterMode(Qt.MatchContains)
        self.edit.setCompleter(self._completer)

        self.btn_apply = QPushButton("Apply")
        self.btn_apply.setToolTip("Apply the filter (Enter)")
        self.btn_apply.clicked.connect(self._apply)
        self.btn_clear = QPushButton("Clear")
        self.btn_clear.setToolTip("Remove filter and sort (Esc in the filter box)")
        self.btn_clear.clicked.connect(self.clearRequested)

        self.btn_export = QToolButton()
        self.btn_export.setText("Export")
        self.btn_export.setToolTip("Export the current view (filter, sort and visible columns)")
        self.btn_export.setPopupMode(QToolButton.InstantPopup)
        menu = QMenu(self.btn_export)
        self.act_csv = QAction("As CSV…", self, triggered=lambda: self.exportRequested.emit("csv"))
        self.act_parquet = QAction("As Parquet…", self, triggered=lambda: self.exportRequested.emit("parquet"))
        menu.addActions([self.act_csv, self.act_parquet])
        self.btn_export.setMenu(menu)

        self.progress = QProgressBar()
        self.progress.setMaximumWidth(140)
        self.progress.setTextVisible(True)
        self.progress.hide()
        self.btn_cancel = QPushButton("Cancel")
        self.btn_cancel.clicked.connect(self.cancelRequested)
        self.btn_cancel.hide()

        self.info = QLabel()
        self.info.setTextInteractionFlags(Qt.TextSelectableByMouse)
        self.legend = TypeLegend()

        top = QHBoxLayout()
        top.setContentsMargins(0, 0, 0, 0)
        top.addWidget(QLabel("Filter:"))
        top.addWidget(self.edit, 1)
        for w in (self.btn_apply, self.btn_clear, self.btn_export, self.progress, self.btn_cancel):
            top.addWidget(w)
        bottom = QHBoxLayout()
        bottom.setContentsMargins(0, 0, 0, 0)
        bottom.addWidget(self.info, 1)
        bottom.addWidget(self.legend)

        lay = QVBoxLayout(self)
        lay.setContentsMargins(4, 4, 4, 2)
        lay.setSpacing(2)
        lay.addLayout(top)
        lay.addLayout(bottom)

    # ------------------------------------------------------------------
    def keyPressEvent(self, event) -> None:  # noqa: N802 - Qt API
        if event.key() == Qt.Key_Escape and self.edit.hasFocus():
            self.edit.clear()
            self.clearRequested.emit()
            return
        super().keyPressEvent(event)

    def _apply(self) -> None:
        self.applyRequested.emit(self.edit.text())

    def remember(self, text: str) -> None:
        text = text.strip()
        if not text:
            return
        self._history = [text, *[h for h in self._history if h != text]][:30]
        self._completer.model().setStringList(self._history)

    def set_history(self, items: list[str]) -> None:
        self._history = [i for i in items if i][:30]
        self._completer.model().setStringList(self._history)

    @property
    def history(self) -> list[str]:
        return list(self._history)

    def set_busy(self, text: str | None, cancellable: bool = True) -> None:
        """Show a progress bar with ``text``; ``None`` hides it."""
        busy = text is not None
        self.progress.setVisible(busy)
        self.btn_cancel.setVisible(busy and cancellable)
        if busy:
            self.progress.setRange(0, 0)  # until DuckDB reports progress
            self.progress.setFormat(text)
            self.info.setText(text)

    def set_progress(self, percent: float | None) -> None:
        if percent is None:
            return
        self.progress.setRange(0, 100)
        self.progress.setValue(int(percent))
        self.progress.setFormat("%p%")

    def set_info(self, text: str, error: bool = False) -> None:
        self.info.setStyleSheet("color: #d03b3b;" if error else "")
        self.info.setText(text)

    def set_enabled(self, on: bool) -> None:
        for w in (self.edit, self.btn_apply, self.btn_clear, self.btn_export):
            w.setEnabled(on)
