"""Main window: lazy table in the centre, schema / columns / stats as toggleable docks."""

from __future__ import annotations

import os

from PySide6.QtCore import QSettings, Qt, QTimer
from PySide6.QtGui import QAction, QKeySequence
from PySide6.QtWidgets import (
    QAbstractItemView,
    QApplication,
    QDockWidget,
    QFileDialog,
    QHeaderView,
    QInputDialog,
    QLabel,
    QMainWindow,
    QMessageBox,
    QTableView,
    QToolBar,
)

from .. import __version__
from ..core.reader import ParquetReader
from ..core.source import resolve
from ..core.stats import human_bytes
from .column_picker import ColumnPicker
from .open_dialog import OpenUrlDialog
from .schema_panel import SchemaPanel
from .stats_panel import StatsPanel
from .table_model import WINDOW_ROWS, ParquetTableModel

try:
    import psutil

    _PROC = psutil.Process()
except Exception:  # noqa: BLE001
    _PROC = None

MAX_RECENT = 10


class MainWindow(QMainWindow):
    def __init__(self, block_size: int = 5_000, cache_blocks: int = 32):
        super().__init__()
        self.block_size = block_size
        self.cache_blocks = cache_blocks
        self.reader: ParquetReader | None = None
        self.model: ParquetTableModel | None = None
        self.settings = QSettings("parquet-profiler", "parquet-profiler")

        self.setWindowTitle("Parquet Profiler")
        self.resize(1400, 860)

        # central table
        self.table = QTableView()
        self.table.setAlternatingRowColors(True)
        self.table.setSelectionBehavior(QAbstractItemView.SelectItems)
        self.table.setWordWrap(False)
        self.table.setVerticalScrollMode(QAbstractItemView.ScrollPerPixel)
        self.table.setHorizontalScrollMode(QAbstractItemView.ScrollPerPixel)
        vh = self.table.verticalHeader()
        vh.setSectionResizeMode(QHeaderView.Fixed)  # never measure rows -> never load off-screen data
        vh.setDefaultSectionSize(22)
        hh = self.table.horizontalHeader()
        hh.setSectionResizeMode(QHeaderView.Interactive)
        hh.setDefaultSectionSize(140)
        self.setCentralWidget(self.table)

        # docks
        self.schema_panel = SchemaPanel()
        self.column_picker = ColumnPicker()
        self.stats_panel = StatsPanel()
        self.column_picker.columnsChanged.connect(self.set_columns)
        self.stats_panel.status.connect(lambda m: self.statusBar().showMessage(m, 5000))

        self.schema_dock = self._dock("Table structure", self.schema_panel, Qt.LeftDockWidgetArea, "schema")
        self.columns_dock = self._dock("Columns", self.column_picker, Qt.LeftDockWidgetArea, "columns")
        self.stats_dock = self._dock("Statistics", self.stats_panel, Qt.BottomDockWidgetArea, "stats")
        self.tabifyDockWidget(self.schema_dock, self.columns_dock)
        self.schema_dock.raise_()
        self.resizeDocks([self.schema_dock], [360], Qt.Horizontal)
        self.resizeDocks([self.stats_dock], [260], Qt.Vertical)

        # status bar
        self.lbl_file = QLabel("No file")
        self.lbl_cache = QLabel()
        self.lbl_mem = QLabel()
        sb = self.statusBar()
        sb.addWidget(self.lbl_file, 1)
        sb.addPermanentWidget(self.lbl_cache)
        sb.addPermanentWidget(self.lbl_mem)
        self._mem_timer = QTimer(self, interval=1000, timeout=self._update_status)
        self._mem_timer.start()

        self._build_actions()
        self._update_status()
        self._set_file_actions_enabled(False)

    # ------------------------------------------------------------ building
    def _dock(self, title, widget, area, name) -> QDockWidget:
        dock = QDockWidget(title, self)
        dock.setObjectName(name)
        dock.setWidget(widget)
        dock.setFeatures(QDockWidget.DockWidgetClosable | QDockWidget.DockWidgetMovable | QDockWidget.DockWidgetFloatable)
        self.addDockWidget(area, dock)
        return dock

    def _build_actions(self) -> None:
        def act(text, slot, shortcut=None, tip=None):
            a = QAction(text, self)
            if shortcut:
                a.setShortcut(QKeySequence(shortcut))
            if tip:
                a.setStatusTip(tip)
            a.triggered.connect(slot)
            return a

        self.act_open = act("&Open file…", self.open_file_dialog, QKeySequence.Open, "Open a local Parquet file")
        self.act_open_url = act("Open &URL…", self.open_url_dialog, "Ctrl+U", "Open from S3, GCS, Azure, HTTP or a path")
        self.act_close = act("&Close", self.close_file, QKeySequence.Close)
        self.act_quit = act("&Quit", self.close, QKeySequence.Quit)
        self.act_goto = act("&Go to row…", self.goto_row_dialog, "Ctrl+G")
        self.act_fit = act("&Fit columns to visible rows", self.fit_columns, "Ctrl+R")
        self.act_profile = act("&Profile selected column", self._profile_current, "Ctrl+P")

        self.act_schema = self.schema_dock.toggleViewAction()
        self.act_schema.setText("Show table &structure")
        self.act_schema.setShortcut("Ctrl+1")
        self.act_columns = self.columns_dock.toggleViewAction()
        self.act_columns.setText("Show &column picker")
        self.act_columns.setShortcut("Ctrl+2")
        self.act_stats = self.stats_dock.toggleViewAction()
        self.act_stats.setText("Show s&tatistics")
        self.act_stats.setShortcut("Ctrl+3")

        mb = self.menuBar()
        m_file = mb.addMenu("&File")
        m_file.addActions([self.act_open, self.act_open_url])
        self.m_recent = m_file.addMenu("Open &recent")
        self.m_recent.aboutToShow.connect(self._fill_recent)
        m_file.addSeparator()
        m_file.addActions([self.act_close, self.act_quit])
        m_view = mb.addMenu("&View")
        m_view.addActions([self.act_schema, self.act_columns, self.act_stats])
        m_view.addSeparator()
        m_view.addAction(self.act_fit)
        m_nav = mb.addMenu("&Data")
        m_nav.addActions([self.act_goto, self.act_profile])
        m_help = mb.addMenu("&Help")
        m_help.addAction(act("&About", self._about))

        tb = QToolBar("Main")
        tb.setObjectName("main_toolbar")
        tb.setMovable(False)
        tb.addActions([self.act_open, self.act_open_url])
        tb.addSeparator()
        tb.addActions([self.act_schema, self.act_columns, self.act_stats])
        tb.addSeparator()
        tb.addActions([self.act_goto, self.act_fit, self.act_profile])
        self.addToolBar(tb)

    def _set_file_actions_enabled(self, on: bool) -> None:
        for a in (self.act_close, self.act_goto, self.act_fit, self.act_profile):
            a.setEnabled(on)

    # ------------------------------------------------------------- opening
    def open_file_dialog(self) -> None:
        start = self.settings.value("last_dir", os.path.expanduser("~"))
        path, _ = QFileDialog.getOpenFileName(self, "Open Parquet file", start, "Parquet (*.parquet *.parq *.pq);;All files (*)")
        if path:
            self.settings.setValue("last_dir", os.path.dirname(path))
            self.open_path(path)

    def open_url_dialog(self) -> None:
        dlg = OpenUrlDialog(self, self.settings.value("last_url", ""))
        if dlg.exec():
            url = dlg.url.text().strip()
            self.settings.setValue("last_url", url)
            self.open_path(url, dlg.storage_options())

    def open_path(self, url: str, storage_options: dict | None = None) -> bool:
        QApplication.setOverrideCursor(Qt.WaitCursor)
        self.statusBar().showMessage(f"Reading footer of {url}…")
        QApplication.processEvents()
        try:
            source = resolve(url, storage_options)
            reader = ParquetReader(source, block_size=self.block_size, cache_blocks=self.cache_blocks)
        except Exception as exc:  # noqa: BLE001
            QApplication.restoreOverrideCursor()
            self.statusBar().clearMessage()
            QMessageBox.critical(self, "Could not open file", f"{url}\n\n{exc}")
            return False
        QApplication.restoreOverrideCursor()
        self.close_file()
        self.reader = reader
        self.model = ParquetTableModel(reader, self)
        self.model.loadFailed.connect(lambda m: self.statusBar().showMessage(f"Read error: {m}", 8000))
        self.table.setModel(self.model)
        self.schema_panel.set_reader(reader)
        self.column_picker.set_columns(
            reader.all_columns, {c: str(reader.column_type(c)) for c in reader.all_columns}, reader.columns
        )
        self.stats_panel.set_reader(reader)
        self._set_file_actions_enabled(True)
        self.setWindowTitle(f"{source.display_name} - Parquet Profiler")
        self._add_recent(url)
        self.statusBar().showMessage("Opened", 3000)
        self._update_status()
        return True

    def close_file(self) -> None:
        if self.model:
            self.model.shutdown()
        self.stats_panel.set_reader(None)
        self.table.setModel(None)
        if self.model:
            self.model.deleteLater()
        self.model = None
        if self.reader:
            self.reader.close()
        self.reader = None
        self.schema_panel.clear()
        self.column_picker.set_columns([], {}, [])
        self._set_file_actions_enabled(False)
        self.setWindowTitle("Parquet Profiler")
        self._update_status()

    # -------------------------------------------------------------- actions
    def set_columns(self, columns: list[str]) -> None:
        if self.model:
            self.model.set_columns(columns)
            self._update_status()

    def goto_row_dialog(self) -> None:
        if not self.model:
            return
        n = self.reader.num_rows
        hi = min(n - 1, 2**31 - 1)  # QInputDialog takes int32
        row, ok = QInputDialog.getInt(self, "Go to row", f"Row number (0 – {n - 1:,}):", 0, 0, max(0, hi))
        if ok:
            self.goto_row(row)

    def goto_row(self, row: int) -> None:
        if not self.model:
            return
        col = max(0, self.table.currentIndex().column())
        idx = self.model.index(self.model.view_row(row), col)
        self.table.scrollTo(idx, QAbstractItemView.PositionAtTop)
        self.table.setCurrentIndex(idx)

    def fit_columns(self) -> None:
        """Size columns to the rows currently on screen (never touches off-screen data)."""
        if not self.model:
            return
        top = self.table.rowAt(0)
        bottom = self.table.rowAt(self.table.viewport().height() - 1)
        if top < 0:
            return
        bottom = bottom if bottom >= 0 else self.model.rowCount() - 1
        fm = self.table.fontMetrics()
        for c in range(self.model.columnCount()):
            texts = [str(self.model.headerData(c, Qt.Horizontal))]
            texts += [str(self.model.data(self.model.index(r, c))) for r in range(top, bottom + 1)]
            w = max(fm.horizontalAdvance(t) for t in texts) + 24
            self.table.setColumnWidth(c, min(max(w, 60), 480))

    def _profile_current(self) -> None:
        if not self.model:
            return
        idx = self.table.currentIndex()
        col = self.model.columns[idx.column()] if idx.isValid() else self.model.columns[0]
        i = self.stats_panel.combo.findData(col)
        if i >= 0:
            self.stats_panel.combo.setCurrentIndex(i)
        self.stats_dock.show()
        self.stats_panel.run_profile()

    # --------------------------------------------------------------- recent
    def _recent(self) -> list[str]:
        v = self.settings.value("recent", [])
        return [v] if isinstance(v, str) else list(v or [])

    def _add_recent(self, url: str) -> None:
        items = [u for u in self._recent() if u != url]
        self.settings.setValue("recent", [url, *items][:MAX_RECENT])

    def _fill_recent(self) -> None:
        self.m_recent.clear()
        items = self._recent()
        if not items:
            self.m_recent.addAction("(empty)").setEnabled(False)
        for u in items:
            self.m_recent.addAction(u, lambda u=u: self.open_path(u))

    # --------------------------------------------------------------- status
    def _update_status(self) -> None:
        if self.reader and self.model:
            r = self.reader
            self.lbl_file.setText(
                f"{r.source.url}   |   {r.num_rows:,} rows · {len(self.model.columns)}/{len(r.all_columns)} columns · "
                f"{r.metadata.num_row_groups:,} row groups"
            )
            if self.model.is_windowed:
                lo = self.model.row_offset
                hi = lo + self.model.rowCount() - 1
                self.lbl_file.setText(self.lbl_file.text() + f" · scrolling rows {lo:,}–{hi:,} (Ctrl+G to move)")
            n, nbytes = r.cache_info
            self.lbl_cache.setText(f"Cache: {n}/{r.cache_blocks} blocks ({human_bytes(nbytes)})")
        else:
            self.lbl_file.setText("No file open. Use File > Open or Ctrl+O.")
            self.lbl_cache.setText("")
        if _PROC is not None:
            self.lbl_mem.setText(f"Memory: {human_bytes(_PROC.memory_info().rss)}")

    def _about(self) -> None:
        QMessageBox.about(
            self,
            "About Parquet Profiler",
            f"<b>Parquet Profiler {__version__}</b><p>Browse and profile huge Parquet files with flat memory use.</p>"
            "<p>pyarrow · fsspec · DuckDB · PySide6</p>",
        )

    def closeEvent(self, event) -> None:  # noqa: N802 - Qt API
        self.settings.setValue("geometry", self.saveGeometry())
        self.settings.setValue("state", self.saveState())
        self.stats_panel.shutdown()
        self.close_file()
        super().closeEvent(event)

    def restore_layout(self) -> None:
        geo, state = self.settings.value("geometry"), self.settings.value("state")
        if geo is not None:
            self.restoreGeometry(geo)
        if state is not None:
            self.restoreState(state)
