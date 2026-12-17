"""Write advice panel: tips for writing the data better, each with code for PyArrow, DuckDB and Spark."""

from __future__ import annotations

from PySide6.QtCore import Qt, QThreadPool, Signal
from PySide6.QtGui import QBrush, QColor, QFontDatabase, QGuiApplication
from PySide6.QtWidgets import (
    QHBoxLayout,
    QLabel,
    QListWidget,
    QListWidgetItem,
    QPlainTextEdit,
    QPushButton,
    QSplitter,
    QTabWidget,
    QVBoxLayout,
    QWidget,
)

from ..core.advice import IMPORTANT, OK, SUGGEST, TOOLS, Advice, DistinctCounter, advise, format_text
from .workers import Task

LEVEL_COLORS = {IMPORTANT: "#c0392b", SUGGEST: "#d35400", OK: "#27ae60"}
LEVEL_MARKS = {IMPORTANT: "●", SUGGEST: "◐", OK: "✓"}
RECIPE = "recipe"


class AdvicePanel(QWidget):
    status = Signal(str)

    def __init__(self, memory_limit: str = "512MB", parent=None):
        super().__init__(parent)
        self.memory_limit = memory_limit
        self.reader = None
        self.advice: Advice | None = None
        self._counter: DistinctCounter | None = None
        self._task = None
        self._run_id = 0

        self.btn_run = QPushButton("Get advice")
        self.btn_run.setToolTip("Measure the layout (footers plus a 100,000-row sample) and suggest how to write it better")
        self.btn_run.clicked.connect(self.run)
        self.btn_run.setEnabled(False)
        self.btn_copy_all = QPushButton("Copy all")
        self.btn_copy_all.setToolTip("Copy the whole advice as text")
        self.btn_copy_all.clicked.connect(self._copy_all)
        self.btn_copy_all.setEnabled(False)
        bar = QHBoxLayout()
        bar.addWidget(self.btn_run)
        bar.addWidget(self.btn_copy_all)
        bar.addStretch(1)
        self.summary = QLabel("Open a file, folder or table, then press Get advice.")
        self.summary.setWordWrap(True)
        self.facts = QLabel("")
        self.facts.setWordWrap(True)
        self.facts.setTextInteractionFlags(Qt.TextSelectableByMouse)

        self.tips = QListWidget()
        self.tips.currentRowChanged.connect(self._show)
        self.why = QLabel("")
        self.why.setWordWrap(True)
        self.why.setTextInteractionFlags(Qt.TextSelectableByMouse)
        self.why.setAlignment(Qt.AlignTop | Qt.AlignLeft)
        self.code_tabs = QTabWidget()
        mono = QFontDatabase.systemFont(QFontDatabase.FixedFont)
        self.code: dict[str, QPlainTextEdit] = {}
        for tool in TOOLS:
            ed = QPlainTextEdit()
            ed.setReadOnly(True)
            ed.setFont(mono)
            ed.setLineWrapMode(QPlainTextEdit.NoWrap)
            self.code[tool] = ed
            self.code_tabs.addTab(ed, tool)
        self.btn_copy = QPushButton("Copy code")
        self.btn_copy.clicked.connect(self._copy_code)
        self.btn_copy.setEnabled(False)
        right = QWidget()
        rl = QVBoxLayout(right)
        rl.setContentsMargins(0, 0, 0, 0)
        rl.addWidget(self.why)
        rl.addWidget(self.code_tabs, 1)
        cl = QHBoxLayout()
        cl.addStretch(1)
        cl.addWidget(self.btn_copy)
        rl.addLayout(cl)
        split = QSplitter(Qt.Horizontal)
        split.addWidget(self.tips)
        split.addWidget(right)
        split.setSizes([380, 620])

        lay = QVBoxLayout(self)
        lay.setContentsMargins(4, 4, 4, 4)
        lay.addLayout(bar)
        lay.addWidget(self.summary)
        lay.addWidget(self.facts)
        lay.addWidget(split, 1)

    @property
    def running(self) -> bool:
        return self._counter is not None

    def set_reader(self, reader) -> None:
        self.cancel()
        self.reader = reader
        self.advice = None
        self.tips.clear()
        self.facts.setText("")
        self._show(-1)
        self.btn_run.setEnabled(reader is not None)
        self.btn_copy_all.setEnabled(False)
        self.summary.setText("Press Get advice to measure the layout and see what to change."
                             if reader is not None else "Open a file, folder or table, then press Get advice.")

    def run(self) -> None:
        if self.reader is None or self.running:
            return
        self._run_id += 1
        run_id = self._run_id
        self._counter = DistinctCounter(self.reader.source, self.memory_limit)
        self.btn_run.setEnabled(False)
        self.summary.setText("Measuring the layout and re-encoding a sample…")
        reader, counter = self.reader, self._counter
        self._task = Task(lambda: advise(reader, distinct_counter=counter))
        self._task.signals.finished.connect(lambda adv, i=run_id: self._done(i, adv))
        self._task.signals.failed.connect(lambda msg, i=run_id: self._failed(i, msg))
        QThreadPool.globalInstance().start(self._task)

    def cancel(self) -> None:
        if self._counter is not None:
            self._counter.interrupt()
            self._run_id += 1
            QThreadPool.globalInstance().waitForDone(5000)
            self._finish()

    def shutdown(self) -> None:
        self.cancel()

    def _finish(self) -> None:
        if self._counter is not None:
            self._counter.close()
        self._counter = None
        self.btn_run.setEnabled(self.reader is not None)

    def _done(self, run_id: int, advice: Advice | None) -> None:
        if run_id != self._run_id or advice is None:
            return
        self._finish()
        self.set_advice(advice)
        self.status.emit(advice.summary())

    def _failed(self, run_id: int, msg: str) -> None:
        if run_id != self._run_id:
            return
        self._finish()
        first = msg.strip().splitlines()[0] if msg.strip() else "error"
        self.summary.setText(f"✗ {first}")

    def set_advice(self, advice: Advice) -> None:
        self.advice = advice
        self.summary.setText(("✓ " if not advice.actionable else "") + advice.summary())
        self.facts.setText(" · ".join(f"<b>{k}</b>: {v}" for k, v in advice.facts.items()))
        self.tips.clear()
        for tip in advice.tips:
            it = QListWidgetItem(f"{LEVEL_MARKS[tip.level]}  {tip.title}")
            it.setForeground(QBrush(QColor(LEVEL_COLORS[tip.level])))
            it.setData(Qt.UserRole, tip)
            it.setToolTip(tip.why)
            self.tips.addItem(it)
        if advice.recipe:
            it = QListWidgetItem("⇒  Rewrite recipe: all changes at once")
            it.setData(Qt.UserRole, RECIPE)
            f = it.font()
            f.setBold(True)
            it.setFont(f)
            self.tips.addItem(it)
        self.btn_copy_all.setEnabled(True)
        self.tips.setCurrentRow(0 if self.tips.count() else -1)

    def _show(self, row: int) -> None:
        it = self.tips.item(row) if row >= 0 else None
        data = it.data(Qt.UserRole) if it is not None else None
        if data == RECIPE and self.advice is not None:
            self.why.setText("One rewrite that applies every suggestion above. Check the output path first; "
                             "the original data is not touched.")
            code = self.advice.recipe
        elif data is not None:
            self.why.setText(data.why)
            code = data.code
        else:
            self.why.setText("")
            code = {}
        for tool, ed in self.code.items():
            ed.setPlainText(code.get(tool, "" if data is None else "Nothing to change."))
        self.btn_copy.setEnabled(bool(code))

    def current_code(self) -> str:
        tool = self.code_tabs.tabText(self.code_tabs.currentIndex())
        return self.code[tool].toPlainText()

    def _copy_code(self) -> None:
        QGuiApplication.clipboard().setText(self.current_code())
        self.status.emit(f"{self.code_tabs.tabText(self.code_tabs.currentIndex())} code copied")

    def _copy_all(self) -> None:
        if self.advice is not None:
            QGuiApplication.clipboard().setText(format_text(self.advice))
            self.status.emit("Advice copied")
