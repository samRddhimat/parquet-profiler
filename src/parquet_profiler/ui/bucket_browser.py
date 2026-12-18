"""Bucket browser: click through the buckets and folders of a saved connection instead of typing a URL."""

from __future__ import annotations

from PySide6.QtCore import Qt, QThreadPool, QTimer, Signal
from PySide6.QtWidgets import (
    QApplication,
    QCheckBox,
    QDialog,
    QDialogButtonBox,
    QHBoxLayout,
    QHeaderView,
    QLabel,
    QLineEdit,
    QPushButton,
    QStyle,
    QTreeWidget,
    QTreeWidgetItem,
    QVBoxLayout,
)

from ..core import browse
from ..core.stats import human_bytes
from .workers import Task

MAX_SHOWN = 5000  # rows put in the list at once; the filter box finds the rest
HEADERS = ["Name", "Type", "Size", "Modified"]


def _first_line(msg: str) -> str:
    msg = (msg or "").strip()
    return msg.splitlines()[0] if msg else "error"


def friendly_error(msg: str) -> str:
    """A listing error with a hint about the usual causes."""
    first = _first_line(msg)
    low = msg.lower()
    if "accessdenied" in low or "forbidden" in low or "403" in low or "signature" in low:
        return f"{first}. Check the connection's keys, or that they may list this bucket."
    if "nosuchbucket" in low or "filenotfound" in low or "no such" in low or "404" in low:
        return f"{first}. The bucket or folder doesn't exist (or isn't visible with these credentials)."
    if "connect" in low or "endpoint" in low or "timeout" in low:
        return f"{first}. Is the server running and the endpoint right?"
    return first


class BucketBrowserDialog(QDialog):
    """Lists one folder level at a time in a worker thread; double-click a folder to go in.

    ``selected_url`` holds the chosen file, folder or table after ``accept()``.
    """

    listed = Signal()  # a listing finished (handy for tests)

    def __init__(self, protocol: str, storage_options: dict | None = None, start: str = "",
                 title: str = "", parent=None, fs=None):
        super().__init__(parent)
        self.protocol = protocol
        self.storage_options = dict(storage_options or {})
        self.selected_url: str | None = None
        self.listing: browse.Listing | None = None
        self.path = start
        self._fs = fs
        self._job = 0
        self._busy = False
        self._tasks: set[Task] = set()
        root_name = browse.ROOT_NAMES.get(protocol, "folders")
        self.setWindowTitle(f"Browse {protocol}:// {root_name}" + (f" with '{title}'" if title else ""))

        style = self.style()
        self._icons = {
            browse.BUCKET: style.standardIcon(QStyle.SP_DriveNetIcon),
            browse.FOLDER: style.standardIcon(QStyle.SP_DirIcon),
            browse.DELTA_TABLE: style.standardIcon(QStyle.SP_FileDialogDetailedView),
            browse.ICEBERG_TABLE: style.standardIcon(QStyle.SP_FileDialogDetailedView),
            browse.PARQUET: style.standardIcon(QStyle.SP_FileIcon),
            browse.FILE: style.standardIcon(QStyle.SP_FileIcon),
        }

        self.btn_up = QPushButton(style.standardIcon(QStyle.SP_FileDialogToParent), "")
        self.btn_up.setToolTip("Up one folder (Backspace)")
        self.btn_up.clicked.connect(self.go_up)
        self.btn_root = QPushButton(root_name.capitalize())
        self.btn_root.setToolTip(f"Show all {root_name} these credentials can list")
        self.btn_root.clicked.connect(lambda: self.navigate(""))
        self.location = QLineEdit()
        self.location.setToolTip("Type a path and press Enter to jump there")
        self.location.returnPressed.connect(self._typed_location)
        self.btn_refresh = QPushButton(style.standardIcon(QStyle.SP_BrowserReload), "")
        self.btn_refresh.setToolTip("List again (F5)")
        self.btn_refresh.clicked.connect(lambda: self.navigate(self.path, refresh=True))
        top = QHBoxLayout()
        top.addWidget(self.btn_up)
        top.addWidget(self.btn_root)
        top.addWidget(QLabel(f"{protocol}://"))
        top.addWidget(self.location, 1)
        top.addWidget(self.btn_refresh)

        self.filter = QLineEdit(placeholderText="Filter names in this folder")
        self.filter.textChanged.connect(self._fill)
        self.show_hidden = QCheckBox("Show _ and . files")
        self.show_hidden.setToolTip("_delta_log, _SUCCESS, .crc files and the like")
        self.show_hidden.toggled.connect(self._fill)
        frow = QHBoxLayout()
        frow.addWidget(self.filter, 1)
        frow.addWidget(self.show_hidden)

        self.tree = QTreeWidget()
        self.tree.setHeaderLabels(HEADERS)
        self.tree.setRootIsDecorated(False)
        self.tree.setUniformRowHeights(True)
        self.tree.setSortingEnabled(False)
        self.tree.header().setSectionResizeMode(0, QHeaderView.Stretch)
        for c in range(1, len(HEADERS)):
            self.tree.header().setSectionResizeMode(c, QHeaderView.ResizeToContents)
        self.tree.itemDoubleClicked.connect(self._activated)
        self.tree.currentItemChanged.connect(lambda *_: self._update_buttons())

        self.banner = QLabel()
        self.banner.setWordWrap(True)
        self.banner.setStyleSheet("color: #1e7d32")
        self.status = QLabel()
        self.status.setWordWrap(True)
        hint = QLabel("Double-click a folder to go in. Open picks the selected Parquet file, folder or table "
                      "(a folder opens all its Parquet files as one table); with nothing selected it opens "
                      "the folder you are in.")
        hint.setWordWrap(True)
        hint.setStyleSheet("color: gray")

        self.buttons = QDialogButtonBox(QDialogButtonBox.Open | QDialogButtonBox.Cancel)
        self.buttons.accepted.connect(self.choose)
        self.buttons.rejected.connect(self.reject)
        for b in self.buttons.buttons():  # Enter in the path box jumps there, it doesn't press Open
            b.setAutoDefault(False)
            b.setDefault(False)

        lay = QVBoxLayout(self)
        lay.addLayout(top)
        lay.addLayout(frow)
        lay.addWidget(self.banner)
        lay.addWidget(self.tree, 1)
        lay.addWidget(self.status)
        lay.addWidget(hint)
        lay.addWidget(self.buttons)
        self.resize(760, 520)
        QTimer.singleShot(0, lambda: self.navigate(start))

    # ------------------------------------------------------------- listing
    def _get_fs(self):
        if self._fs is None:
            self._fs = browse.filesystem(self.protocol, self.storage_options)
        return self._fs

    def _start(self, fn, *args, done=None, failed=None) -> Task:
        task = Task(fn, *args)
        self._tasks.add(task)

        def finish(res, task=task):
            self._tasks.discard(task)
            if done:
                done(res)

        def fail(msg, task=task):
            self._tasks.discard(task)
            if failed:
                failed(msg)

        task.signals.finished.connect(finish)
        task.signals.failed.connect(fail)
        QThreadPool.globalInstance().start(task)
        return task

    def navigate(self, path: str, refresh: bool = False) -> None:
        self._job += 1
        job = self._job
        self.path = path.strip().strip("/") if self.protocol not in ("file", "local") else path
        self.location.setText(self.path)
        self.status.setText("Listing…")
        self.banner.setText("")
        self.banner.hide()
        self.tree.clear()
        self._set_busy(True)

        def run():
            return browse.list_folder(self._get_fs(), self.path, self.protocol, refresh)

        self._start(run, done=lambda res, job=job: self._listed(job, res),
                    failed=lambda msg, job=job: self._failed(job, msg))

    def _listed(self, job: int, listing: browse.Listing) -> None:
        if job != self._job:
            return
        self._set_busy(False)
        self.listing = listing
        self.path = listing.path
        self.location.setText(listing.path)
        if listing.table:
            self.banner.setText(f"This folder is a {browse.KIND_LABELS[listing.table]}. Press Open to open it "
                                "(with nothing selected).")
            self.banner.show()
        self._fill()
        self.listed.emit()
        if any(e.kind == browse.FOLDER for e in listing.entries):
            fs = self._get_fs()
            self._start(browse.probe_tables, fs, listing, browse.MAX_PROBES, lambda job=job: job != self._job,
                        done=lambda found, job=job: self._probed(job, found))

    def _probed(self, job: int, found: dict) -> None:
        if job != self._job or not found or self.listing is None:
            return
        for e in self.listing.entries:
            if e.path in found:
                e.kind = found[e.path]
        self._fill()

    def _failed(self, job: int, msg: str) -> None:
        if job != self._job:
            return
        self._set_busy(False)
        self.listing = None
        self.status.setText("✗ " + friendly_error(msg))
        self._update_buttons()
        self.listed.emit()

    def _set_busy(self, busy: bool) -> None:
        self.btn_refresh.setEnabled(not busy)
        if busy and not self._busy:
            QApplication.setOverrideCursor(Qt.BusyCursor)
        elif not busy and self._busy:
            QApplication.restoreOverrideCursor()
        self._busy = busy
        self._update_buttons()

    def _fill(self) -> None:
        self.tree.clear()
        if self.listing is None:
            return
        needle = self.filter.text().strip().lower()
        hidden = self.show_hidden.isChecked()
        shown = [e for e in self.listing.entries
                 if (hidden or not e.is_hidden) and (not needle or needle in e.name.lower())]
        items = []
        for e in shown[:MAX_SHOWN]:
            it = QTreeWidgetItem([e.name, browse.KIND_LABELS[e.kind],
                                  human_bytes(e.size) if e.size is not None else "",
                                  e.mtime.astimezone().strftime("%Y-%m-%d %H:%M") if e.mtime else ""])
            it.setIcon(0, self._icons[e.kind])
            it.setData(0, Qt.UserRole, e)
            it.setTextAlignment(2, Qt.AlignRight | Qt.AlignVCenter)
            if not e.openable:
                for c in range(len(HEADERS)):
                    it.setForeground(c, self.palette().placeholderText())
            items.append(it)
        self.tree.addTopLevelItems(items)
        n_all = len(self.listing.entries)
        bits = [f"{len(shown):,} item(s)"]
        if len(shown) > MAX_SHOWN:
            bits = [f"showing {MAX_SHOWN:,} of {len(shown):,} items: type in the filter box to narrow them"]
        if n_all != len(shown):
            bits.append(f"{n_all - len(shown):,} hidden by the filter" if needle else
                        f"{n_all - len(shown):,} hidden (_ and . names)")
        if self.listing.parquet_files:
            bits.append(f"{self.listing.parquet_files:,} Parquet file(s) here")
        self.status.setText(" · ".join(bits))
        self._update_buttons()

    # ------------------------------------------------------------- actions
    def selected_entry(self) -> browse.Entry | None:
        it = self.tree.currentItem()
        return it.data(0, Qt.UserRole) if it is not None and it.isSelected() else None

    def _update_buttons(self) -> None:
        e = self.selected_entry()
        ok = (e.openable if e is not None else bool(self.path)) and self.listing is not None
        self.buttons.button(QDialogButtonBox.Open).setEnabled(ok)
        self.btn_up.setEnabled(bool(self.path) and self.path not in ("/",))

    def go_up(self) -> None:
        if self.path:
            self.navigate(browse.parent(self.path))

    def _typed_location(self) -> None:
        text = self.location.text().strip()
        if "://" in text:
            proto, text = browse.split_url(text)
            if proto != self.protocol:
                self.status.setText(f"✗ This browser lists {self.protocol}:// only.")
                return
        self.navigate(browse.start_folder(text))

    def _activated(self, item: QTreeWidgetItem, _col: int = 0) -> None:
        e: browse.Entry = item.data(0, Qt.UserRole)
        if e.kind in (browse.BUCKET, browse.FOLDER):
            self.navigate(e.path)
        elif e.openable:
            self._choose(e.path)

    def choose(self) -> None:
        e = self.selected_entry()
        if e is not None:
            if e.openable:
                self._choose(e.path)
        elif self.path and self.listing is not None:
            self._choose(self.path)

    def _choose(self, path: str) -> None:
        self.selected_url = browse.to_url(self.protocol, path)
        self.accept()

    def keyPressEvent(self, event) -> None:  # noqa: N802 - Qt API
        if event.key() == Qt.Key_Backspace and not self.location.hasFocus() and not self.filter.hasFocus():
            self.go_up()
            return
        if event.key() == Qt.Key_F5:
            self.navigate(self.path, refresh=True)
            return
        super().keyPressEvent(event)

    def done(self, r: int) -> None:  # noqa: D401 - Qt API
        self._job += 1  # drop late results
        self._set_busy(False)
        super().done(r)
