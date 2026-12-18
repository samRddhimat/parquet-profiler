"""Main window: filter bar and lazy table in the centre, schema / columns / stats as toggleable docks."""

from __future__ import annotations

import json
import os

from PySide6.QtCore import QEvent, QSettings, Qt, QThreadPool, QTimer
from PySide6.QtGui import QAction, QKeySequence
from PySide6.QtWidgets import (
    QTabBar,
    QAbstractItemView,
    QApplication,
    QDockWidget,
    QVBoxLayout,
    QWidget,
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
from ..core.connections import ConnectionStore, merge_options
from ..core.query import QueryEngine, QueryError, QueryResult, SortKey, ViewSpec
from ..core import drift
from ..core.reader import ParquetReader, SchemaMismatchError
from ..core.source import resolve
from ..core.stats import human_bytes
from .column_picker import ColumnPicker
from .compare_dialog import CompareSchemasDialog
from .connections_dialog import ConnectionsDialog
from .drift_dialog import DriftDialog
from .filter_bar import FilterBar
from .open_dialog import OpenUrlDialog
from .row_group_panel import RowGroupPanel
from .skew_panel import SkewPanel
from .history_dialog import HistoryDialog
from .advice_panel import AdvicePanel
from .data_diff_dialog import DataDiffDialog
from .partition_panel import PartitionPanel
from .pii_panel import PiiPanel
from .rules_panel import RulesPanel
from .schema_panel import SchemaPanel
from .stats_panel import StatsPanel, default_report_name
from .table_model import ParquetTableModel
from .workers import Task

try:
    import psutil

    _PROC = psutil.Process()
except Exception:  # noqa: BLE001
    _PROC = None

MAX_RECENT = 10
ABOUT_THANKS = "Thanks to all the Gurus who made me what I'm now."


class MainWindow(QMainWindow):
    def __init__(self, block_size: int = 5_000, cache_blocks: int = 32, duckdb_memory: str = "512MB",
                 connections: ConnectionStore | None = None):
        super().__init__()
        self.connections = connections if connections is not None else ConnectionStore()
        self.block_size = block_size
        self.cache_blocks = cache_blocks
        self.duckdb_memory = duckdb_memory
        self.reader: ParquetReader | None = None
        self.model: ParquetTableModel | None = None
        self.engine: QueryEngine | None = None  # DuckDB, created the first time a filter/sort/export runs
        self.spec = ViewSpec()  # filter + sort currently shown
        self._job = 0  # id of the latest filter/sort request; older results are thrown away
        self._tasks: set[Task] = set()  # keep running tasks alive
        self._exporting = False
        self.settings = QSettings("parquet-profiler", "parquet-profiler")
        self._quiet = False  # tests: don't block on message boxes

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
        hh.setSectionsClickable(True)
        hh.sectionClicked.connect(self._header_clicked)
        hh.setToolTip("")

        # filter bar above the table
        self.filter_bar = FilterBar()
        self.filter_bar.applyRequested.connect(self.apply_filter)
        self.filter_bar.clearRequested.connect(self.clear_view)
        self.filter_bar.cancelRequested.connect(self.cancel_jobs)
        self.filter_bar.exportRequested.connect(self.export_dialog)
        self.filter_bar.set_history(self._setting_list("filter_history"))
        central = QWidget()
        cl = QVBoxLayout(central)
        cl.setContentsMargins(0, 0, 0, 0)
        cl.setSpacing(0)
        cl.addWidget(self.filter_bar)
        cl.addWidget(self.table, 1)
        self.setCentralWidget(central)
        self._progress_timer = QTimer(self, interval=250, timeout=self._poll_progress)

        # docks
        self.schema_panel = SchemaPanel()
        self.column_picker = ColumnPicker()
        self.stats_panel = StatsPanel(memory_limit=duckdb_memory)
        self.row_group_panel = RowGroupPanel(memory_limit=duckdb_memory)
        self.skew_panel = SkewPanel(memory_limit=duckdb_memory)
        self.skew_panel.status.connect(lambda m: self.statusBar().showMessage(m, 5000))
        self.stats_panel.skew_provider = lambda: [self.skew_panel.last_result]
        self.partition_panel = PartitionPanel()
        self.partition_panel.filterRequested.connect(self._filter_from_panel)
        self.partition_panel.status.connect(lambda m: self.statusBar().showMessage(m, 8000))
        self.rules_panel = RulesPanel(memory_limit=duckdb_memory, settings=self.settings)
        self.rules_panel.filterRequested.connect(self._filter_from_panel)
        self.rules_panel.status.connect(lambda m: self.statusBar().showMessage(m, 8000))
        self.advice_panel = AdvicePanel(memory_limit=duckdb_memory)
        self.advice_panel.status.connect(lambda m: self.statusBar().showMessage(m, 8000))
        self.pii_panel = PiiPanel()
        self.pii_panel.filterRequested.connect(self._filter_from_panel)
        self.pii_panel.status.connect(lambda m: self.statusBar().showMessage(m, 8000))
        self.column_picker.columnsChanged.connect(self.set_columns)
        self.stats_panel.status.connect(lambda m: self.statusBar().showMessage(m, 5000))
        self.row_group_panel.status.connect(lambda m: self.statusBar().showMessage(m, 5000))
        self.row_group_panel.gotoRow.connect(self._goto_file_row)
        self.stats_panel.reportRequested.connect(self.report_dialog)

        self.schema_dock = self._dock("Table structure", self.schema_panel, Qt.LeftDockWidgetArea, "schema")
        self.columns_dock = self._dock("Columns", self.column_picker, Qt.LeftDockWidgetArea, "columns",
                                       tab_with=self.schema_dock)
        bottom = Qt.BottomDockWidgetArea
        self.stats_dock = self._dock("Statistics", self.stats_panel, bottom, "stats")
        self.row_groups_dock = self._dock("Row groups", self.row_group_panel, bottom, "row_groups", self.stats_dock)
        self.skew_dock = self._dock("Key skew", self.skew_panel, bottom, "key_skew", self.stats_dock)
        self.partitions_dock = self._dock("Partitions", self.partition_panel, bottom, "partitions", self.stats_dock)
        self.rules_dock = self._dock("Quality rules", self.rules_panel, bottom, "quality_rules", self.stats_dock)
        self.advice_dock = self._dock("Write advice", self.advice_panel, bottom, "write_advice", self.stats_dock)
        self.pii_dock = self._dock("Personal data", self.pii_panel, bottom, "personal_data", self.stats_dock)
        self.schema_dock.raise_()
        self.stats_dock.raise_()
        self.resizeDocks([self.schema_dock], [360], Qt.Horizontal)
        self.resizeDocks([self.stats_dock], [260], Qt.Vertical)

        # status bar
        self.lbl_file = QLabel("No file")
        self.lbl_cache = QLabel()
        self.lbl_mem = QLabel()
        self.lbl_drift = QLabel()  # warning when a folder's files don't all share one schema
        self.lbl_drift.setTextFormat(Qt.RichText)
        self.lbl_drift.linkActivated.connect(lambda _: self.drift_dialog())
        self.lbl_drift.hide()
        sb = self.statusBar()
        sb.addWidget(self.lbl_file, 1)
        sb.addPermanentWidget(self.lbl_drift)
        sb.addPermanentWidget(self.lbl_cache)
        sb.addPermanentWidget(self.lbl_mem)
        self._mem_timer = QTimer(self, interval=1000, timeout=self._update_status)
        self._mem_timer.start()

        self._build_actions()
        self._update_status()
        self._set_file_actions_enabled(False)

    # ------------------------------------------------------------ building
    def _dock(self, title, widget, area, name, tab_with: QDockWidget | None = None) -> QDockWidget:
        dock = QDockWidget(title, self)
        dock.setObjectName(name)
        dock.setWidget(widget)
        dock.setFeatures(QDockWidget.DockWidgetClosable | QDockWidget.DockWidgetMovable | QDockWidget.DockWidgetFloatable)
        if tab_with is None:
            self.addDockWidget(area, dock)
        else:
            # straight into the other dock's tab group: adding it to the area first and tabifying
            # afterwards leaves a stray empty tab bar behind in some Qt versions
            self.tabifyDockWidget(tab_with, dock)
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
        self.act_open_folder = act("Open f&older…", self.open_folder_dialog, "Ctrl+Shift+O",
                                   "Open every Parquet file in a folder (e.g. a partitioned table) as one table")
        self.act_open_url = act("Open &URL…", self.open_url_dialog, "Ctrl+U",
                                "Open a file, folder or glob from S3, MinIO, GCS, Azure, HTTP or a path")
        self.act_connections = act("Co&nnections…", self.connections_dialog, None,
                                   "Saved connections for MinIO, S3, GCS and Azure")
        self.act_drift = act("Schema &drift report…", self.drift_dialog, "Ctrl+Shift+D",
                             "Which file of a folder changed the schema, and is the change safe")
        self.act_compare = act("Compare &schemas…", self.compare_dialog, "Ctrl+Shift+C",
                               "Compare the schemas of two files or folders")
        self.act_close = act("&Close", self.close_file, QKeySequence.Close)
        self.act_quit = act("&Quit", self.close, QKeySequence.Quit)
        self.act_goto = act("&Go to row…", self.goto_row_dialog, "Ctrl+G")
        self.act_fit = act("&Fit columns to visible rows", self.fit_columns, "Ctrl+R")
        self.act_profile = act("&Profile selected column", self._profile_current, "Ctrl+P")
        self.act_skew = act("Check &key skew…", self._skew_current, "Ctrl+K",
                            "Find keys that repeat heavily (data skew) in the ticked key columns")
        self.act_report = act("Save profile &report…", self.report_dialog, "Ctrl+Shift+P",
                              "Profile every shown column and save an HTML report")
        self.act_filter = act("&Filter…", self._focus_filter, "Ctrl+F", "Type a SQL WHERE condition")
        self.act_clear_view = act("C&lear filter and sort", self.clear_view, "Ctrl+Shift+F")
        self.act_export = act("&Export view…", lambda: self.export_dialog(None), "Ctrl+E",
                              "Export the filtered/sorted view to CSV or Parquet")
        self.act_color_cells = act("Color cells by &data type", self._toggle_color_cells)
        self.act_color_cells.setCheckable(True)
        self.act_color_cells.setChecked(self.settings.value("color_cells", True, type=bool))

        self.act_schema = self.schema_dock.toggleViewAction()
        self.act_schema.setText("Show table &structure")
        self.act_schema.setShortcut("Ctrl+1")
        self.act_columns = self.columns_dock.toggleViewAction()
        self.act_columns.setText("Show &column picker")
        self.act_columns.setShortcut("Ctrl+2")
        self.act_stats = self.stats_dock.toggleViewAction()
        self.act_stats.setText("Show s&tatistics")
        self.act_stats.setShortcut("Ctrl+3")
        self.act_row_groups = self.row_groups_dock.toggleViewAction()
        self.act_row_groups.setText("Show &row groups")
        self.act_row_groups.setShortcut("Ctrl+4")
        self.act_skew_dock = self.skew_dock.toggleViewAction()
        self.act_skew_dock.setText("Show &key skew")
        self.act_skew_dock.setShortcut("Ctrl+5")
        self.act_partitions = self.partitions_dock.toggleViewAction()
        self.act_partitions.setText("Show &partitions")
        self.act_partitions.setShortcut("Ctrl+6")
        self.act_rules = self.rules_dock.toggleViewAction()
        self.act_rules.setText("Show &quality rules")
        self.act_rules.setShortcut("Ctrl+7")
        self.act_advice_dock = self.advice_dock.toggleViewAction()
        self.act_advice_dock.setText("Show &write advice")
        self.act_advice_dock.setShortcut("Ctrl+8")
        self.act_pii_dock = self.pii_dock.toggleViewAction()
        self.act_pii_dock.setText("Show personal &data")
        self.act_pii_dock.setShortcut("Ctrl+9")
        self.act_pii = act("Scan for &personal data", self._run_pii, "Ctrl+Shift+I",
                           "Find columns that look like emails, phone numbers, Aadhaar, PAN or card numbers")
        self.act_data_diff = act("Compare &data…", self.data_diff_dialog, "Ctrl+Shift+K",
                                 "Compare two files, folders or table versions row by row on key columns")
        self.act_advise = act("&Write advice", self._run_advice, "Ctrl+Shift+W",
                              "Suggest row group size, compression, sort order, partitions and encodings, "
                              "with code for PyArrow, DuckDB and Spark")
        self.act_history = act("Table &history…", self.history_dialog, "Ctrl+Shift+H",
                               "Versions of a Delta Lake or Iceberg table; open an older one (time travel)")
        self.act_run_rules = act("Run &quality rules", self._run_rules, "Ctrl+Shift+R",
                                 "Run the rules in the Quality rules panel on every file")

        mb = self.menuBar()
        m_file = mb.addMenu("&File")
        m_file.addActions([self.act_open, self.act_open_folder, self.act_open_url])
        self.m_recent = m_file.addMenu("Open &recent")
        self.m_recent.aboutToShow.connect(self._fill_recent)
        m_file.addSeparator()
        m_file.addActions([self.act_history, self.act_connections, self.act_compare, self.act_data_diff, self.act_drift])
        m_file.addSeparator()
        m_file.addActions([self.act_close, self.act_quit])
        m_view = mb.addMenu("&View")
        m_view.addActions([self.act_schema, self.act_columns, self.act_stats, self.act_row_groups, self.act_skew_dock,
                           self.act_partitions, self.act_rules, self.act_advice_dock,
                           self.act_pii_dock])
        m_view.addSeparator()
        m_view.addActions([self.act_fit, self.act_color_cells])
        m_nav = mb.addMenu("&Data")
        m_nav.addActions([self.act_filter, self.act_clear_view, self.act_export])
        m_nav.addSeparator()
        m_nav.addActions([self.act_goto, self.act_profile, self.act_skew, self.act_report, self.act_run_rules,
                          self.act_advise, self.act_pii, self.act_drift])
        m_help = mb.addMenu("&Help")
        m_help.addAction(act("&About", self._about))

        tb = QToolBar("Main")
        tb.setObjectName("main_toolbar")
        tb.setMovable(False)
        tb.addActions([self.act_open, self.act_open_folder, self.act_open_url])
        tb.addSeparator()
        tb.addActions([self.act_schema, self.act_columns, self.act_stats, self.act_row_groups, self.act_skew_dock,
                       self.act_partitions, self.act_rules, self.act_advice_dock,
                           self.act_pii_dock])
        tb.addSeparator()
        tb.addActions([self.act_goto, self.act_fit, self.act_profile, self.act_report])
        self.addToolBar(tb)

    def _set_file_actions_enabled(self, on: bool) -> None:
        for a in (self.act_close, self.act_goto, self.act_fit, self.act_profile, self.act_report, self.act_skew,
                  self.act_filter, self.act_clear_view, self.act_export, self.act_run_rules,
                  self.act_advise, self.act_pii):
            a.setEnabled(on)
        self.act_history.setEnabled(bool(on and self.reader is not None and self.reader.source.table is not None))
        self.filter_bar.set_enabled(on)

    # ------------------------------------------------------------- opening
    def open_file_dialog(self) -> None:
        start = self.settings.value("last_dir", os.path.expanduser("~"))
        path, _ = QFileDialog.getOpenFileName(self, "Open Parquet file", start, "Parquet (*.parquet *.parq *.pq);;All files (*)")
        if path:
            self.settings.setValue("last_dir", os.path.dirname(path))
            self.open_path(path)

    def open_folder_dialog(self) -> None:
        start = self.settings.value("last_dir", os.path.expanduser("~"))
        path = QFileDialog.getExistingDirectory(self, "Open a folder of Parquet files", start)
        if path:
            self.settings.setValue("last_dir", os.path.dirname(path.rstrip("/\\")) or path)
            self.open_path(path)

    def open_url_dialog(self) -> None:
        dlg = OpenUrlDialog(self, self.settings.value("last_url", ""), store=self.connections,
                            connection=self.settings.value("last_connection", "") or None)
        if dlg.exec():
            url = dlg.url.text().strip()
            self.settings.setValue("last_url", url)
            self.settings.setValue("last_connection", dlg.connection_name() or "")
            self.open_path(url, dlg.storage_options(), connection=dlg.connection_name(), as_of=dlg.as_of_value())

    def connections_dialog(self) -> None:
        ConnectionsDialog(self.connections, self).exec()

    def history_dialog(self) -> HistoryDialog | None:
        """Snapshots of the open Delta Lake / Iceberg table; picking one reopens the table as of then."""
        if self.reader is None or self.reader.source.table is None:
            return None
        src = self.reader.source
        dlg = HistoryDialog(src.table, self)
        dlg.openRequested.connect(lambda v, url=src.url, c=src.connection: self.open_path(url, connection=c, as_of=v))
        shown = None if src.table.snapshot.current else src.table.snapshot.id
        dlg.compareRequested.connect(lambda v, url=src.url, c=src.connection, s=shown:
                                     self.data_diff_dialog(a=(url, c, v), b=(url, c, s)))
        dlg.setModal(False)
        dlg.show()
        self._history = dlg
        return dlg

    def _run_rules(self) -> None:
        self.rules_dock.show()
        self.rules_dock.raise_()
        self.rules_panel.run()

    def _run_pii(self) -> None:
        self.pii_dock.show()
        self.pii_dock.raise_()
        self.pii_panel.run()

    def data_diff_dialog(self, a=None, b=None) -> DataDiffDialog:
        """Compare data; side A starts as the open file (for a table, the version shown), B empty."""
        keys = None
        if a is None and self.reader is not None:
            src = self.reader.source
            a = (src.url, src.connection, src.table.snapshot.id if src.table is not None and
                 not src.table.snapshot.current else None)
        if self.reader is not None:
            from ..core.data_diff import guess_keys

            keys = guess_keys(self.reader.all_columns, self.reader.all_columns)
        dlg = DataDiffDialog(self, self.connections, a=a, b=b, keys=keys, memory_limit=self.duckdb_memory)
        dlg.setModal(False)
        dlg.show()
        self._data_diff = dlg  # keep it alive
        if a is not None and b is not None and keys:
            dlg.compare()
        return dlg

    def _run_advice(self) -> None:
        self.advice_dock.show()
        self.advice_dock.raise_()
        self.advice_panel.run()

    def _filter_from_panel(self, where: str) -> None:
        self.filter_bar.edit.setText(where)
        self.apply_filter(where)

    def drift_dialog(self, url: str | None = None, connection: str | None = None) -> DriftDialog:
        """Open the drift report; for an open folder it shows at once from the footers already read."""
        report = None
        if url is None and self.reader is not None and self.reader.source.is_dataset:
            url, connection = self.reader.source.url, self.reader.source.connection
            report = drift.from_reader(self.reader)
        dlg = DriftDialog(self, self.connections, url or "", connection, report)
        dlg.setModal(False)
        dlg.show()
        self._drift = dlg  # keep it alive
        return dlg

    def _check_drift(self) -> None:
        r = self.reader
        n = r.schema_versions if (r and r.source.is_dataset) else 1
        if n <= 1:
            self.lbl_drift.hide()
            return
        rep = drift.from_reader(r)
        bad = len(rep.breaking)
        what = f"{bad} breaking change(s)" if bad else "safe changes only"
        self.lbl_drift.setText(f'<span style="color:#c0392b">⚠</span> {n} schema versions across '
                               f'{r.num_files:,} files ({what}) · <a href="drift">Drift report</a>')
        self.lbl_drift.setToolTip(rep.summary())
        self.lbl_drift.show()
        self.statusBar().showMessage(f"Files in this folder don't all share one schema: {rep.summary()}", 10000)

    def compare_dialog(self) -> CompareSchemasDialog:
        """Open the schema comparison; side A starts as the open file, if any."""
        a = (self.reader.source.url, self.reader.source.connection) if self.reader else None
        dlg = CompareSchemasDialog(self, self.connections, a=a)
        dlg.setModal(False)
        dlg.show()
        self._compare = dlg  # keep it alive
        return dlg

    def open_path(self, url: str, storage_options: dict | None = None, connection: str | None = None,
                  as_of=None) -> bool:
        QApplication.setOverrideCursor(Qt.WaitCursor)
        self.statusBar().showMessage(f"Reading footer of {url}…")
        QApplication.processEvents()
        try:
            opts = dict(storage_options or {})
            if connection:
                opts = merge_options(self.connections.storage_options(connection), opts)
            source = resolve(url, opts, connection=connection, as_of=as_of)
            if source.is_dataset:
                self.statusBar().showMessage(f"Reading footers of {len(source.files):,} files in {url}…")
                QApplication.processEvents()
            reader = ParquetReader(source, block_size=self.block_size, cache_blocks=self.cache_blocks)
        except SchemaMismatchError as exc:
            QApplication.restoreOverrideCursor()
            self.statusBar().clearMessage()
            box = QMessageBox(QMessageBox.Warning, "Files don't match",
                              f"{url}\n\nThe files in this folder can't be read as one table:\n{exc}", parent=self)
            show = box.addButton("Show drift report", QMessageBox.AcceptRole)
            box.addButton(QMessageBox.Close)
            if not self._quiet:
                box.exec()
            if self._quiet or box.clickedButton() is show:
                self.drift_dialog(url, connection).run()
            return False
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
        self.model.color_cells = self.act_color_cells.isChecked()
        self.table.setModel(self.model)
        self.spec = ViewSpec()
        hidden = f" ({source.table.delete_note})" if source.table is not None and source.table.delete_note else ""
        self.filter_bar.set_info(f"{reader.num_rows:,} rows{hidden}. Type a filter or click a column header to sort.")
        self.schema_panel.set_reader(reader)
        self.column_picker.set_columns(
            reader.all_columns, {c: reader.column_type(c) for c in reader.all_columns}, reader.columns
        )
        self.stats_panel.set_reader(reader)
        self.row_group_panel.set_reader(reader)
        self.skew_panel.set_reader(reader)
        self.partition_panel.set_reader(reader)
        self.rules_panel.set_reader(reader)
        self.advice_panel.set_reader(reader)
        self.pii_panel.set_reader(reader)
        self._set_file_actions_enabled(True)
        if source.table is not None:
            files = f" ({source.table.label}, {reader.num_files:,} files)"
        else:
            files = f" ({reader.num_files:,} files)" if source.is_dataset else ""
        self.setWindowTitle(f"{source.display_name}{files} - Parquet Profiler")
        self._add_recent(url, connection)
        self._check_drift()
        if self.lbl_drift.isHidden():
            self.statusBar().showMessage("Opened", 3000)
        self._update_status()
        return True

    def close_file(self) -> None:
        self._job += 1  # results of running jobs are dropped
        if self.engine:
            self.engine.interrupt()
            self._wait_jobs()
        self.filter_bar.set_busy(None)
        self._progress_timer.stop()
        if self.model:
            self.model.shutdown()
        self.stats_panel.set_reader(None)
        self.row_group_panel.set_reader(None)
        self.skew_panel.set_reader(None)
        self.partition_panel.set_reader(None)
        self.rules_panel.set_reader(None)
        self.advice_panel.set_reader(None)
        self.pii_panel.set_reader(None)
        self.table.setModel(None)
        if self.model:
            self.model.deleteLater()
        self.model = None
        if self.reader:
            self.reader.close()
        self.reader = None
        if self.engine:
            self.engine.close()
        self.engine = None
        self.spec = ViewSpec()
        self._update_sort_indicator()
        self.filter_bar.set_info("")
        self.schema_panel.clear()
        self.column_picker.set_columns([], {}, [])
        self._set_file_actions_enabled(False)
        self.setWindowTitle("Parquet Profiler")
        self.lbl_drift.hide()
        self._update_status()

    # -------------------------------------------------------------- actions
    def set_columns(self, columns: list[str]) -> None:
        if self.model:
            if self._exporting:
                self.filter_bar.set_info("Wait for the export to finish (or cancel it) before changing columns.", error=True)
                return
            self._job += 1
            self.model.set_columns(columns)
            if not self.spec.is_identity:
                # sorting on a hidden column still works: DuckDB reads it just for the sort
                self.apply_view(self.spec)
            self._update_status()

    def goto_row_dialog(self) -> None:
        if not self.model:
            return
        n = self.model.rows.num_rows
        if n == 0:
            return
        hi = min(n - 1, 2**31 - 1)  # QInputDialog takes int32
        what = "Result row" if self.model.is_view else "Row number"
        row, ok = QInputDialog.getInt(self, "Go to row", f"{what} (0 – {n - 1:,}):", 0, 0, max(0, hi))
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
            # header: text + type dot + room for the sort arrow
            w = fm.horizontalAdvance(str(self.model.headerData(c, Qt.Horizontal))) + 48
            texts = [str(self.model.data(self.model.index(r, c))) for r in range(top, bottom + 1)]
            w = max([w] + [fm.horizontalAdvance(t) + 24 for t in texts])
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

    def _goto_file_row(self, row: int) -> None:
        """Jump to a row number of the file (from the row-group view)."""
        if not self.model:
            return
        if self.model.is_view:
            self.statusBar().showMessage("Clear the filter and sort to jump to a file row", 5000)
            return
        self.goto_row(row)

    def _skew_current(self) -> None:
        """Show the Key skew panel; with no key ticked yet, use the selected column, then run."""
        if not self.model:
            return
        self.skew_dock.show()
        self.skew_dock.raise_()
        if not self.skew_panel.key:
            idx = self.table.currentIndex()
            col = self.model.columns[idx.column()] if idx.isValid() else self.model.columns[0]
            self.skew_panel.set_key([col])
        self.skew_panel.run()

    def report_dialog(self) -> None:
        """Ask where to save, then profile the shown columns into an HTML report (background)."""
        if not self.model or self.stats_panel.running:
            return
        start = self.settings.value("last_report_dir", os.path.expanduser("~"))
        path, _ = QFileDialog.getSaveFileName(
            self, "Save profile report", os.path.join(start, default_report_name(self.reader)), "HTML (*.html *.htm)")
        if not path:
            return
        if not path.lower().endswith((".html", ".htm")):
            path += ".html"
        self.settings.setValue("last_report_dir", os.path.dirname(path))
        self.save_report(path)

    def save_report(self, path: str) -> None:
        if not self.model:
            return
        self.stats_dock.show()
        self.stats_dock.raise_()
        self.stats_panel.save_report(path, self.model.columns)

    # ------------------------------------------------------ filter and sort
    def _focus_filter(self) -> None:
        self.filter_bar.edit.setFocus()
        self.filter_bar.edit.selectAll()

    def apply_filter(self, where: str) -> None:
        self.apply_view(ViewSpec(where, self.spec.sort))

    def clear_view(self) -> None:
        self.filter_bar.edit.clear()
        self.apply_view(ViewSpec())

    def _header_clicked(self, section: int) -> None:
        """Click: sort by this column (ascending, descending, off). Shift+click: add a sort key."""
        if not self.model:
            return
        col = self.model.columns[section]
        keys = list(self.spec.sort)
        current = next((k for k in keys if k.column == col), None)
        if current is None:
            new = SortKey(col, True)
        elif current.ascending:
            new = SortKey(col, False)
        else:
            new = None  # third click removes it
        shift = bool(QApplication.keyboardModifiers() & Qt.ShiftModifier)
        if shift:
            idx = keys.index(current) if current else len(keys)
            keys = [k for k in keys if k.column != col]
            if new is not None:
                keys.insert(min(idx, len(keys)), new)
        else:
            keys = [new] if new is not None else []
        self.apply_view(ViewSpec(self.spec.where, tuple(keys)))

    def _ensure_engine(self) -> QueryEngine:
        if self.engine is None:
            self.engine = QueryEngine(self.reader.source, self.reader.all_columns, memory_limit=self.duckdb_memory)
        return self.engine

    def apply_view(self, spec: ViewSpec) -> None:
        """Show ``spec`` (filter + sort). The heavy work runs in the background."""
        if not self.model:
            return
        if self._exporting:
            self.filter_bar.set_info("Wait for the export to finish (or cancel it) before changing the view.", error=True)
            return
        self._job += 1
        job = self._job
        if self.engine:
            self.engine.interrupt()  # a newer request replaces any running one
        if spec.is_identity:
            self.spec = spec
            self.model.set_view(None)
            self._view_changed()
            return
        engine = self._ensure_engine()
        try:
            engine.select_sql(spec, self.model.reader.columns)  # quick syntax check, no I/O
        except QueryError as exc:
            self.filter_bar.set_info(f"Filter error: {exc}", error=True)
            return
        self.filter_bar.set_busy(self._busy_text(spec))
        self._progress_timer.start()
        task = Task(engine.run, spec, self.model.reader.columns, self.block_size, self.cache_blocks)
        task.signals.finished.connect(lambda res, job=job: self._view_ready(job, res))
        task.signals.failed.connect(lambda msg, job=job, spec=spec: self._view_failed(job, spec, msg))
        self._start(task)

    @staticmethod
    def _busy_text(spec: ViewSpec) -> str:
        return "Filtering…" if spec.clean_where and not spec.sort else ("Sorting…" if not spec.clean_where else "Filtering and sorting…")

    def _view_ready(self, job: int, result: QueryResult) -> None:
        if job != self._job or not self.model:
            result.close()  # superseded by a newer request
            return
        self._jobs_idle()
        self.spec = result.spec
        if result.spec.clean_where:
            self.filter_bar.remember(result.spec.where)
            self.settings.setValue("filter_history", self.filter_bar.history)
        self.model.set_view(result)
        self._view_changed()

    def _view_failed(self, job: int, spec: ViewSpec, msg: str) -> None:
        if job != self._job:
            return
        self._jobs_idle()
        first = msg.strip().splitlines()[0] if msg.strip() else "error"
        if "interrupt" in msg.lower():
            self.filter_bar.set_info("Cancelled. Still showing: " + self.spec.describe())
        else:
            self.filter_bar.set_info(f"Filter error: {first}", error=True)
        self._update_sort_indicator()

    def _view_changed(self) -> None:
        self._update_sort_indicator()
        self.stats_panel.set_filter(self.spec.clean_where)
        self.row_group_panel.set_filter(self.spec.clean_where)
        self.skew_panel.set_filter(self.spec.clean_where)
        r, m = self.reader, self.model
        if m.is_view:
            n = m.rows.num_rows
            pct = f" ({100 * n / r.num_rows:.2f}%)" if r.num_rows else ""
            self.filter_bar.set_info(f"{n:,} of {r.num_rows:,} rows{pct}  ·  {self.spec.describe()}")
        else:
            self.filter_bar.set_info(f"{r.num_rows:,} rows (no filter or sort)")
        self._update_status()

    def _update_sort_indicator(self) -> None:
        hh = self.table.horizontalHeader()
        keys = self.spec.sort
        cols = self.model.columns if self.model else []
        if keys and keys[0].column in cols:
            hh.setSortIndicatorShown(True)
            hh.setSortIndicator(cols.index(keys[0].column), Qt.AscendingOrder if keys[0].ascending else Qt.DescendingOrder)
        else:
            hh.setSortIndicatorShown(False)

    def cancel_jobs(self) -> None:
        self._job += 1
        if self.engine:
            self.engine.interrupt()
        self._jobs_idle()
        self.filter_bar.set_info("Cancelled. Showing: " + self.spec.describe())
        self._update_sort_indicator()

    # --------------------------------------------------------------- export
    def export_dialog(self, fmt: str | None = None) -> None:
        if not self.model or self._exporting:
            return
        start = self.settings.value("last_export_dir", os.path.expanduser("~"))
        filters = {"csv": "CSV (*.csv)", "parquet": "Parquet (*.parquet)"}
        order = [fmt] if fmt else ["parquet", "csv"]
        order += [f for f in filters if f not in order]
        base = os.path.splitext(self.reader.source.display_name)[0] + ("_view" if self.model.is_view else "")
        path, chosen = QFileDialog.getSaveFileName(
            self, "Export current view", os.path.join(start, f"{base}.{order[0]}"), ";;".join(filters[f] for f in order)
        )
        if not path:
            return
        fmt = "csv" if chosen.startswith("CSV") or path.lower().endswith(".csv") else "parquet"
        ext = "." + fmt
        if not path.lower().endswith(ext):
            path += ext
        self.settings.setValue("last_export_dir", os.path.dirname(path))
        self.export_to(path, fmt)

    def export_to(self, path: str, fmt: str) -> None:
        """Stream the current view (filter, sort, shown columns) to ``path`` in the background."""
        if not self.model or self._exporting:
            return
        engine = self._ensure_engine()
        result = self.model.rows if self.model.is_view else None
        self._exporting = True
        self.filter_bar.set_busy(f"Exporting {fmt.upper()}…")
        self._progress_timer.start()
        task = Task(engine.export, path, fmt, self.model.columns, result)
        task.signals.finished.connect(lambda n, path=path: self._export_done(path, n))
        task.signals.failed.connect(lambda msg, path=path: self._export_failed(path, msg))
        self._start(task)

    def _export_done(self, path: str, n: int) -> None:
        self._exporting = False
        self._jobs_idle()
        rows = f"{n:,} rows" if n >= 0 else "rows"
        self.filter_bar.set_info(f"Exported {rows} to {path}")
        self.statusBar().showMessage(f"Exported {rows} to {path}", 8000)

    def _export_failed(self, path: str, msg: str) -> None:
        self._exporting = False
        self._jobs_idle()
        first = msg.strip().splitlines()[0] if msg.strip() else "error"
        cancelled = "interrupt" in msg.lower()
        self.filter_bar.set_info("Export cancelled." if cancelled else f"Export failed: {first}", error=not cancelled)

    # ----------------------------------------------------------- background
    def _start(self, task: Task) -> None:
        self._tasks.add(task)
        task.signals.finished.connect(lambda *_: self._tasks.discard(task))
        task.signals.failed.connect(lambda *_: self._tasks.discard(task))
        QThreadPool.globalInstance().start(task)

    def _jobs_idle(self) -> None:
        if self.engine and self.engine.busy:
            return  # something else (e.g. an export) still runs; keep the bar
        self.filter_bar.set_busy(None)
        self._progress_timer.stop()

    def _poll_progress(self) -> None:
        if self.engine:
            self.filter_bar.set_progress(self.engine.progress())

    def _wait_jobs(self, msecs: int = 5000) -> None:
        QThreadPool.globalInstance().waitForDone(msecs)
        QApplication.processEvents()

    # ---------------------------------------------------------------- colors
    def _toggle_color_cells(self, on: bool) -> None:
        self.settings.setValue("color_cells", on)
        if self.model:
            self.model.set_color_cells(on)

    def changeEvent(self, event) -> None:  # noqa: N802 - Qt API
        if event.type() in (QEvent.PaletteChange, QEvent.ApplicationPaletteChange, QEvent.StyleChange):
            if self.model:
                self.model.refresh_theme()
            self.schema_panel.refresh_colors()
            self.column_picker.refresh_colors()
            self.filter_bar.legend.refresh()
            self.stats_panel.refresh_colors()
            self.row_group_panel.refresh_colors()
            self.skew_panel.refresh_colors()
        super().changeEvent(event)

    def _setting_list(self, key: str) -> list[str]:
        v = self.settings.value(key, [])
        return [v] if isinstance(v, str) else list(v or [])

    # --------------------------------------------------------------- recent
    def recent(self) -> list[tuple[str, str | None]]:
        """Recently opened ``(url, connection name)``, newest first.

        Only the URL and the connection's name are kept, never storage options,
        so no secret ends up in the settings.
        """
        out = []
        for item in self._setting_list("recent"):
            try:
                d = json.loads(item) if item.startswith("{") else {"url": item}
                out.append((str(d["url"]), d.get("connection") or None))
            except (ValueError, KeyError, TypeError):
                continue
        return out

    def _add_recent(self, url: str, connection: str | None = None) -> None:
        items = [(u, c) for u, c in self.recent() if u != url]
        items.insert(0, (url, connection))
        self.settings.setValue("recent", [json.dumps({"url": u, "connection": c}) for u, c in items[:MAX_RECENT]])

    def clear_recent(self) -> None:
        self.settings.setValue("recent", [])

    def _fill_recent(self) -> None:
        self.m_recent.clear()
        items = self.recent()
        if not items:
            self.m_recent.addAction("(empty)").setEnabled(False)
        for u, c in items:
            label = f"{u}   [{c}]" if c else u
            if c and c not in self.connections:
                label += " (connection deleted)"
            self.m_recent.addAction(label, lambda u=u, c=c: self.open_recent(u, c))
        if items:
            self.m_recent.addSeparator()
            self.m_recent.addAction("Clear list", self.clear_recent)

    def open_recent(self, url: str, connection: str | None = None) -> bool:
        if connection and connection not in self.connections:
            QMessageBox.warning(self, "Connection not found",
                                f"{url} was opened with the connection '{connection}', which no longer exists.\n"
                                "Opening it with credentials from the environment instead.")
            connection = None
        return self.open_path(url, connection=connection)

    # --------------------------------------------------------------- status
    def _update_status(self) -> None:
        if self.reader and self.model:
            r = self.reader
            m = self.model
            shown = f"{m.rows.num_rows:,} of {r.num_rows:,} rows" if m.is_view else f"{r.num_rows:,} rows"
            if getattr(r, "deleted_rows", 0):
                shown += f" ({r.deleted_rows:,} deleted hidden)"
            files = f" · {r.num_files:,} files" if r.source.is_dataset else ""
            if r.source.table is not None:
                files = f" · {r.source.table.label}" + files
            conn = f" [{r.source.connection}]" if r.source.connection else ""
            self.lbl_file.setText(
                f"{r.source.url}{conn}{files}   |   {shown} · {len(m.columns)}/{len(r.all_columns)} columns · "
                f"{r.metadata.num_row_groups:,} row groups"
            )
            if m.is_windowed:
                lo = m.row_offset
                hi = lo + m.rowCount() - 1
                self.lbl_file.setText(self.lbl_file.text() + f" · scrolling rows {lo:,}–{hi:,} (Ctrl+G to move)")
            n, nbytes = m.rows.cache_info
            text = f"Cache: {n}/{m.rows.cache_blocks} blocks ({human_bytes(nbytes)})"
            if self.engine and m.is_view:
                text += f" · view on disk: {human_bytes(self.engine.disk_usage())}"
            self.lbl_cache.setText(text)
        else:
            self.lbl_file.setText("No file open. Use File > Open or Ctrl+O.")
            self.lbl_cache.setText("")
        if _PROC is not None:
            self.lbl_mem.setText(f"Memory: {human_bytes(_PROC.memory_info().rss)}")

    @staticmethod
    def about_text() -> str:
        """HTML shown in Help > About. The thanks line stays last."""
        return (
            f"<b>Parquet Profiler {__version__}</b>"
            "<p>Browse and profile huge Parquet files with flat memory use.</p>"
            "<p>Copyright 2026 Gooseberry<br>"
            "Licensed under the Apache License, Version 2.0.</p>"
            "<p>Built with pyarrow (Apache 2.0), DuckDB (MIT), fsspec (BSD), keyring (MIT) and "
            "PySide6 / Qt for Python (LGPL 3.0). See THIRD_PARTY_NOTICES.md.</p>"
            f"<p><i>{ABOUT_THANKS}</i></p>"
        )

    def _about(self) -> None:
        QMessageBox.about(self, "About Parquet Profiler", self.about_text())

    def closeEvent(self, event) -> None:  # noqa: N802 - Qt API
        self.settings.setValue("geometry", self.saveGeometry())
        self.settings.setValue("state", self.saveState())
        if self.engine:
            self.engine.interrupt()
        self.stats_panel.shutdown()
        self.row_group_panel.shutdown()
        self.skew_panel.shutdown()
        self.rules_panel.shutdown()
        self.advice_panel.shutdown()
        self.pii_panel.shutdown()
        self.close_file()
        super().closeEvent(event)

    def restore_layout(self) -> None:
        geo, state = self.settings.value("geometry"), self.settings.value("state")
        if geo is not None:
            self.restoreGeometry(geo)
        if state is not None:
            self.restoreState(state)
        QTimer.singleShot(0, self.hide_stray_tab_bars)

    def hide_stray_tab_bars(self) -> None:
        """Work around a Qt 6 glitch: when two dock areas both hold tabbed docks, Qt can leave an
        old, unused tab bar behind (it shows as a second row of dock tabs at the window's bottom).
        A bar whose tabs are a strict subset of another bar's tabs is such a leftover."""
        bars = [b for b in self.findChildren(QTabBar) if b.parent() is self and not b.isHidden()]
        tabs = [{b.tabText(i) for i in range(b.count())} for b in bars]
        for bar, names in zip(bars, tabs):
            if any(names < other for other in tabs):
                bar.hide()

    def showEvent(self, event) -> None:  # noqa: N802 - Qt API
        super().showEvent(event)
        QTimer.singleShot(0, self.hide_stray_tab_bars)
