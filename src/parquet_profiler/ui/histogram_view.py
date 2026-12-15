"""A small histogram widget: thin bars in the column's type color, hover for the numbers."""

from __future__ import annotations

from PySide6.QtCore import QPointF, QRectF, QSize, Qt
from PySide6.QtGui import QColor, QPainter, QPainterPath, QPalette, QPen
from PySide6.QtWidgets import QSizePolicy, QToolTip, QWidget

from ..core.profile import Histogram
from . import type_colors


class HistogramView(QWidget):
    """Paints a :class:`Histogram`. One series, so no legend: the title says what it is."""

    def __init__(self, parent=None):
        super().__init__(parent)
        self.hist: Histogram | None = None
        self.category = "other"
        self.title = ""
        self._hover = -1
        self.setMouseTracking(True)
        self.setMinimumHeight(120)
        self.setSizePolicy(QSizePolicy.Expanding, QSizePolicy.Expanding)

    def sizeHint(self) -> QSize:  # noqa: N802 - Qt API
        return QSize(360, 160)

    def set_histogram(self, hist: Histogram | None, category: str = "other", title: str = "") -> None:
        self.hist, self.category, self.title = hist, category, title
        self._hover = -1
        self.update()

    def clear(self) -> None:
        self.set_histogram(None)

    # ------------------------------------------------------------ geometry
    def _plot_rect(self) -> QRectF:
        fm = self.fontMetrics()
        peak = max(self.hist.counts) if self.hist and self.hist.counts else 0
        left = fm.horizontalAdvance(f"{peak:,}") + 10
        top = fm.height() + 8
        return QRectF(left, top, max(10, self.width() - left - 8), max(10, self.height() - top - fm.height() - 10))

    def _bin_at(self, x: float) -> int:
        if not self.hist or not self.hist.counts:
            return -1
        r = self._plot_rect()
        if not r.left() <= x <= r.right():
            return -1
        i = int((x - r.left()) / (r.width() / len(self.hist.counts)))
        return min(i, len(self.hist.counts) - 1)

    def bin_tooltip(self, i: int) -> str:
        h = self.hist
        c = h.counts[i]
        total = h.total or 1
        return f"{h.label(i)}\n{c:,} rows ({100 * c / total:.1f}%)"

    # -------------------------------------------------------------- events
    def mouseMoveEvent(self, event) -> None:  # noqa: N802 - Qt API
        i = self._bin_at(event.position().x())
        if i != self._hover:
            self._hover = i
            self.update()
        if i >= 0:
            QToolTip.showText(event.globalPosition().toPoint(), self.bin_tooltip(i), self)
        else:
            QToolTip.hideText()

    def leaveEvent(self, event) -> None:  # noqa: N802 - Qt API
        self._hover = -1
        self.update()
        super().leaveEvent(event)

    def paintEvent(self, event) -> None:  # noqa: N802 - Qt API
        p = QPainter(self)
        p.setRenderHint(QPainter.Antialiasing)
        pal = self.palette()
        text = pal.color(QPalette.PlaceholderText)
        fm = self.fontMetrics()
        if not self.hist or not self.hist.counts:
            p.setPen(text)
            p.drawText(self.rect(), Qt.AlignCenter, "No distribution for this column")
            return
        h = self.hist
        r = self._plot_rect()
        p.setPen(pal.color(QPalette.WindowText))
        p.drawText(QPointF(r.left(), fm.ascent() + 2), self.title)
        peak = max(h.counts) or 1
        dark = type_colors.is_dark(pal)
        grid = QColor("#303030" if dark else "#e7e7e7")
        axis = QColor("#474747" if dark else "#c2c2c2")
        # recessive grid: the peak line and the baseline
        p.setPen(QPen(grid, 1))
        p.drawLine(QPointF(r.left(), r.top()), QPointF(r.right(), r.top()))
        p.setPen(QPen(axis, 1))
        p.drawLine(QPointF(r.left(), r.bottom()), QPointF(r.right(), r.bottom()))
        p.setPen(text)
        p.drawText(QRectF(0, r.top() - fm.height() / 2, r.left() - 6, fm.height()), Qt.AlignRight | Qt.AlignVCenter, f"{peak:,}")
        p.drawText(QRectF(0, r.bottom() - fm.height() / 2, r.left() - 6, fm.height()), Qt.AlignRight | Qt.AlignVCenter, "0")
        # bars: 2px gap, rounded top corners, flat on the baseline
        color = type_colors.accent(self.category, dark)
        n = len(h.counts)
        slot = r.width() / n
        gap = 2.0 if slot > 4 else 0.0
        p.setPen(Qt.NoPen)
        for i, c in enumerate(h.counts):
            if not c:
                continue
            bh = r.height() * c / peak
            x = r.left() + i * slot + gap / 2
            w = max(1.0, slot - gap)
            rad = min(4.0, w / 2, bh)
            path = QPainterPath()
            path.moveTo(x, r.bottom())
            path.lineTo(x, r.bottom() - bh + rad)
            path.quadTo(x, r.bottom() - bh, x + rad, r.bottom() - bh)
            path.lineTo(x + w - rad, r.bottom() - bh)
            path.quadTo(x + w, r.bottom() - bh, x + w, r.bottom() - bh + rad)
            path.lineTo(x + w, r.bottom())
            path.closeSubpath()
            col = QColor(color)
            if self._hover >= 0 and i != self._hover:
                col.setAlpha(150)
            p.setBrush(col)
            p.drawPath(path)
        # first and last edge labels
        p.setPen(text)
        first = h.label(0).split(" – ")[0].split("–")[0]
        last = h.label(n - 1)
        last = last.split(" – ")[-1] if " – " in last else last.split("–")[-1]
        y = r.bottom() + 4
        p.drawText(QRectF(r.left(), y, r.width() / 2, fm.height()), Qt.AlignLeft, first)
        p.drawText(QRectF(r.center().x(), y, r.width() / 2, fm.height()), Qt.AlignRight, last)
        p.end()
