"""Quality rules panel: write rules, run them on every file, see what passes and fails."""

from __future__ import annotations

from PySide6.QtCore import QSettings, Qt, QThreadPool, Signal
from PySide6.QtGui import QBrush, QColor, QFont, QFontDatabase, QGuiApplication
from PySide6.QtWidgets import (
    QCheckBox,
    QFileDialog,
    QHBoxLayout,
    QHeaderView,
    QLabel,
    QPlainTextEdit,
    QPushButton,
    QSplitter,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
    QWidget,
)

from ..core.rules import EXAMPLE, WHOLE_TABLE, RuleError, RuleRunner, RulesReport, file_schemas, format_text, parse_rules
from .workers import Task

STATUS_COLORS = {"pass": "#27ae60", "warn": "#d35400", "fail": "#c0392b", "error in rule": "#c0392b"}
HEADERS = ["Status", "Rule", "File", "Rows checked", "Failing", "Details"]


class RulesPanel(QWidget):
    filterRequested = Signal(str)
    status = Signal(str)

    def __init__(self, memory_limit: str = "512MB", settings: QSettings | None = None, parent=None):
        super().__init__(parent)
        self.memory_limit = memory_limit
        self.settings = settings
        self.reader = None
        self.report: RulesReport | None = None
        self._runner: RuleRunner | None = None
        self._task: Task | None = None
        self._run_id = 0

        self.editor = QPlainTextEdit()
        self.editor.setPlaceholderText(EXAMPLE)
        self.editor.setFont(QFontDatabase.systemFont(QFontDatabase.FixedFont))
        if settings is not None:
            self.editor.setPlainText(settings.value("quality_rules", "") or "")
        self.btn_run = QPushButton("Run rules")
        self.btn_run.clicked.connect(self.run)
        self.btn_cancel = QPushButton("Cancel")
        self.btn_cancel.setEnabled(False)
        self.btn_cancel.clicked.connect(self.cancel)
        btn_load = QPushButton("Load…")
        btn_load.clicked.connect(self._load)
        btn_save = QPushButton("Save…")
        btn_save.clicked.connect(self._save)
        btn_copy = QPushButton("Copy report")
        btn_copy.clicked.connect(self._copy)
        self.only_problems = QCheckBox("Only problems")
        self.only_problems.setChecked(True)
        self.only_problems.toggled.connect(lambda _: self._fill())
        bar = QHBoxLayout()
        for w in (self.btn_run, self.btn_cancel, btn_load, btn_save):
            bar.addWidget(w)
        bar.addWidget(self.only_problems)
        bar.addStretch(1)
        bar.addWidget(btn_copy)
        self.summary = QLabel("Write rules on the left (one per line), then Run. Double-click a failure to "
                              "show its rows.")
        self.summary.setWordWrap(True)
        self.table = QTableWidget(0, len(HEADERS))
        self.table.setHorizontalHeaderLabels(HEADERS)
        self.table.verticalHeader().hide()
        self.table.setEditTriggers(QTableWidget.NoEditTriggers)
        self.table.setSelectionBehavior(QTableWidget.SelectRows)
        self.table.horizontalHeader().setSectionResizeMode(QHeaderView.Interactive)
        self.table.horizontalHeader().setStretchLastSection(True)
        self.table.cellDoubleClicked.connect(self._double_clicked)
        right = QWidget()
        rl = QVBoxLayout(right)
        rl.setContentsMargins(0, 0, 0, 0)
        rl.addWidget(self.summary)
        rl.addWidget(self.table, 1)
        split = QSplitter(Qt.Horizontal)
        split.addWidget(self.editor)
        split.addWidget(right)
        split.setSizes([320, 800])
        lay = QVBoxLayout(self)
        lay.setContentsMargins(4, 4, 4, 4)
        lay.addLayout(bar)
        lay.addWidget(split, 1)

    @property
    def running(self) -> bool:
        return self._runner is not None

    def set_reader(self, reader) -> None:
        self.cancel()
        self.reader = reader
        self.report = None
        self.table.setRowCount(0)
        self.btn_run.setEnabled(reader is not None)

    def set_rules(self, text: str) -> None:
        self.editor.setPlainText(text)

    def run(self) -> None:
        if self.reader is None or self.running:
            return
        text = self.editor.toPlainText()
        if self.settings is not None:
            self.settings.setValue("quality_rules", text)
        try:
            rules = parse_rules(text)
        except RuleError as exc:
            self.summary.setText(f"✗ {exc}")
            return
        if not rules:
            self.summary.setText("No rules yet. Examples are shown in the editor.")
            return
        self._run_id += 1
        run_id = self._run_id
        self._runner = RuleRunner(self.reader.source, file_schemas(self.reader), self.memory_limit)
        self.btn_run.setEnabled(False)
        self.btn_cancel.setEnabled(True)
        self.summary.setText(f"Running {len(rules)} rule(s) on {self.reader.num_files:,} file(s)…")
        self._task = Task(self._runner.run, rules)
        self._task.signals.finished.connect(lambda rep, i=run_id: self._done(i, rep))
        self._task.signals.failed.connect(lambda msg, i=run_id: self._failed(i, msg))
        QThreadPool.globalInstance().start(self._task)

    def cancel(self) -> None:
        if self._runner is not None:
            self._runner.interrupt()
            self._run_id += 1
            QThreadPool.globalInstance().waitForDone(5000)
            self._finish()
            self.summary.setText("Cancelled.")

    def shutdown(self) -> None:
        self.cancel()

    def _finish(self) -> None:
        if self._runner is not None:
            self._runner.close()
        self._runner = None
        self.btn_run.setEnabled(self.reader is not None)
        self.btn_cancel.setEnabled(False)

    def _done(self, run_id: int, report: RulesReport) -> None:
        if run_id != self._run_id:
            return
        self._finish()
        self.report = report
        text = report.summary()
        self.summary.setText(("✓ " if report.ok and not report.warnings else "⚠ ") + text)
        self.status.emit(text)
        self._fill()

    def _failed(self, run_id: int, msg: str) -> None:
        if run_id != self._run_id:
            return
        self._finish()
        first = msg.strip().splitlines()[0] if msg.strip() else "error"
        self.summary.setText(f"✗ {first}")

    def _fill(self) -> None:
        r = self.report
        if r is None:
            return
        shown = [x for x in r.results if not (self.only_problems.isChecked() and x.status == "pass")]
        self.table.setRowCount(len(shown))
        bold = QFont()
        bold.setBold(True)
        for i, res in enumerate(shown):
            f = res.file if res.file == WHOLE_TABLE else res.file.rsplit("/", 1)[-1]
            cells = [res.status, res.rule.text, f, "" if res.checked is None else f"{res.checked:,}",
                     "" if res.failing is None else f"{res.failing:,}", res.message]
            for c, v in enumerate(cells):
                it = QTableWidgetItem(v)
                if c == 0:
                    it.setForeground(QBrush(QColor(STATUS_COLORS.get(res.status, "#000"))))
                if c == 2:
                    it.setToolTip(res.file)
                    if res.file == WHOLE_TABLE:
                        it.setFont(bold)
                if c in (3, 4):
                    it.setTextAlignment(Qt.AlignRight | Qt.AlignVCenter)
                it.setData(Qt.UserRole, r.results.index(res))
                self.table.setItem(i, c, it)
        self.table.resizeColumnsToContents()

    def failing_filter(self, index: int) -> str | None:
        """SQL WHERE for the rows behind result ``index`` (that rule, that file)."""
        res = self.report.results[index]
        where = res.rule.failing_filter()
        if where is None:
            return None
        if res.file != WHOLE_TABLE and self.reader.source.is_dataset:
            url = self.reader.source.file_url(res.file).replace("'", "''")
            where = f"({where}) AND filename = '{url}'"
        return where

    def _double_clicked(self, row: int, _col: int) -> None:
        idx = self.table.item(row, 0).data(Qt.UserRole)
        res = self.report.results[idx]
        if res.passed or res.error:
            return
        where = self.failing_filter(idx)
        if where:
            self.filterRequested.emit(where)
        else:
            self.status.emit(f"'{res.rule.text}' can't be shown as a row filter. {res.message}")

    def _load(self) -> None:
        path, _ = QFileDialog.getOpenFileName(self, "Load rules", "", "Rules (*.rules *.txt);;All files (*)")
        if path:
            with open(path, encoding="utf-8") as f:
                self.editor.setPlainText(f.read())

    def _save(self) -> None:
        path, _ = QFileDialog.getSaveFileName(self, "Save rules", "quality.rules", "Rules (*.rules *.txt)")
        if path:
            with open(path, "w", encoding="utf-8") as f:
                f.write(self.editor.toPlainText())

    def _copy(self) -> None:
        if self.report:
            QGuiApplication.clipboard().setText(format_text(self.report))
