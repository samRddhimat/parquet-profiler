"""Colors for column data types, with light and dark variants.

Every Arrow type falls into one *category* (number, text, date/time, ...). Each
category has an accent color used for the dots in the table header, schema
panel and column picker, and a faint tint of the same color for table cells.

The eight hues and their order come from a palette checked for color-vision
deficiency in both themes. Color is never the only cue: the legend, header
tooltips and the schema panel always name the category in text too.
"""

from __future__ import annotations

from PySide6.QtCore import Qt
from PySide6.QtGui import QBrush, QColor, QIcon, QPainter, QPalette, QPixmap
from PySide6.QtWidgets import QApplication, QHBoxLayout, QLabel, QWidget

from ..core.types import (  # noqa: F401 - re-exported for the rest of the UI
    CATEGORIES,
    DARK,
    LABELS,
    LIGHT,
    TINT_ALPHA,
    type_category,
)


def is_dark(palette: QPalette | None = None) -> bool:
    """True when the current Qt theme has a dark background."""
    if palette is None:
        app = QApplication.instance()
        if app is None:
            return False
        palette = app.palette()
    return palette.color(QPalette.Base).lightness() < 128


def accent(category: str, dark: bool | None = None) -> QColor:
    dark = is_dark() if dark is None else dark
    return QColor((DARK if dark else LIGHT).get(category, (DARK if dark else LIGHT)["other"]))


def tint(category: str, dark: bool | None = None) -> QColor:
    dark = is_dark() if dark is None else dark
    c = accent(category, dark)
    c.setAlpha(TINT_ALPHA[dark])
    return c


_icon_cache: dict[tuple[str, bool, int], QIcon] = {}


def dot_icon(category: str, dark: bool | None = None, size: int = 10) -> QIcon:
    """A small filled circle in the category's accent color."""
    dark = is_dark() if dark is None else dark
    key = (category, dark, size)
    icon = _icon_cache.get(key)
    if icon is None:
        pm = QPixmap(size, size)
        pm.fill(Qt.transparent)
        p = QPainter(pm)
        p.setRenderHint(QPainter.Antialiasing)
        p.setPen(Qt.NoPen)
        p.setBrush(QBrush(accent(category, dark)))
        p.drawEllipse(0, 0, size, size)
        p.end()
        icon = _icon_cache[key] = QIcon(pm)
    return icon


class TypeLegend(QWidget):
    """A row of colored dots with category names. Repaints itself when the theme changes."""

    def __init__(self, parent=None, categories: list[str] | None = None):
        super().__init__(parent)
        self._keys = categories or [k for k, _ in CATEGORIES]
        self._lay = QHBoxLayout(self)
        self._lay.setContentsMargins(4, 0, 4, 0)
        self._lay.setSpacing(10)
        self._labels: list[tuple[str, QLabel, QLabel]] = []
        for key in self._keys:
            dot, text = QLabel(), QLabel(LABELS[key])
            item = QWidget()
            il = QHBoxLayout(item)
            il.setContentsMargins(0, 0, 0, 0)
            il.setSpacing(4)
            il.addWidget(dot)
            il.addWidget(text)
            self._lay.addWidget(item)
            self._labels.append((key, dot, text))
        self.setToolTip("Column colors by data type")
        self.refresh()

    def refresh(self) -> None:
        dark = is_dark(self.palette())
        for key, dot, _ in self._labels:
            dot.setPixmap(dot_icon(key, dark).pixmap(10, 10))

    def changeEvent(self, event) -> None:  # noqa: N802 - Qt API
        if event.type() in (event.Type.PaletteChange, event.Type.ApplicationPaletteChange, event.Type.StyleChange):
            self.refresh()
        super().changeEvent(event)
