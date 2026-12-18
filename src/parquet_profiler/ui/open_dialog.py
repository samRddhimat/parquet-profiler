"""Dialog for opening a file, folder or glob by URL, with a saved connection and optional fsspec options."""

from __future__ import annotations

import json

from PySide6.QtWidgets import (
    QComboBox,
    QDialog,
    QDialogButtonBox,
    QFormLayout,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QPlainTextEdit,
    QPushButton,
    QVBoxLayout,
)

from ..core.connections import KINDS, PROTOCOLS, ConnectionStore, merge_options

NO_CONNECTION = "(none: credentials from the environment)"

HELP = (
    "Examples:\n"
    "  s3://my-bucket/path/file.parquet          (Amazon S3, or MinIO with a MinIO connection)\n"
    "  s3://my-bucket/sales/                     (a folder: every Parquet file in it, as one table)\n"
    "  s3://my-bucket/sales/year=2024/*.parquet  (a glob)\n"
    "  gs://my-bucket/file.parquet\n"
    "  abfs://container/path/file.parquet\n"
    "  https://example.com/data/file.parquet\n"
    "  /mnt/container-volume/file.parquet\n"
    "  s3://lake/warehouse/orders               (a Delta Lake or Iceberg table: found automatically)\n\n"
    "Folders named key=value (year=2024/month=01) become columns. Browse… lists the buckets and folders of\n"
    "the chosen connection (or of the s3://, gs:// or abfs:// URL typed above) so you can click your way there.\n"
    "Pick a saved connection for MinIO, keys or a custom endpoint; with none, credentials come from your\n"
    "environment (AWS profile, gcloud, az login). Extra storage options are fsspec JSON, e.g. {\"anon\": true}."
)


class OpenUrlDialog(QDialog):
    def __init__(self, parent=None, url: str = "", options: str = "", store: ConnectionStore | None = None,
                 connection: str | None = None):
        super().__init__(parent)
        self.setWindowTitle("Open Parquet from URL")
        self.store = store
        self.url = QLineEdit(url, placeholderText="s3://bucket/key.parquet or s3://bucket/folder/")
        self.btn_browse = QPushButton("Browse…")
        self.btn_browse.setToolTip("Click through the buckets and folders of the connection below")
        self.btn_browse.clicked.connect(self.browse)
        url_row = QHBoxLayout()
        url_row.addWidget(self.url, 1)
        url_row.addWidget(self.btn_browse)
        self.connection = QComboBox()
        self.btn_manage = QPushButton("Manage…")
        self.btn_manage.clicked.connect(self._manage)
        self.btn_manage.setEnabled(store is not None)
        conn_row = QHBoxLayout()
        conn_row.addWidget(self.connection, 1)
        conn_row.addWidget(self.btn_manage)
        self._fill_connections(connection)
        self.as_of = QLineEdit(placeholderText="latest; or a version / snapshot id, or a date like 2026-12-01")
        self.as_of.setToolTip("Delta Lake and Iceberg tables only: open the table as it was then (time travel)")
        self.options = QPlainTextEdit(options)
        self.options.setPlaceholderText('{"anon": true}')
        self.options.setFixedHeight(60)
        self.error = QLabel()
        self.error.setStyleSheet("color: #c0392b")
        self.error.setWordWrap(True)

        form = QFormLayout()
        form.addRow("URL or path", url_row)
        form.addRow("Connection", conn_row)
        form.addRow("Table version", self.as_of)
        form.addRow("Extra storage options (JSON)", self.options)

        buttons = QDialogButtonBox(QDialogButtonBox.Open | QDialogButtonBox.Cancel)
        buttons.accepted.connect(self._accept)
        buttons.rejected.connect(self.reject)

        lay = QVBoxLayout(self)
        lay.addLayout(form)
        help_label = QLabel(HELP)
        help_label.setStyleSheet("color: gray")
        lay.addWidget(help_label)
        lay.addWidget(self.error)
        lay.addWidget(buttons)
        self.resize(640, 0)

    def _fill_connections(self, select: str | None) -> None:
        self.connection.clear()
        self.connection.addItem(NO_CONNECTION, None)
        if self.store is not None:
            for name in self.store.names():
                c = self.store.get(name)
                self.connection.addItem(f"{name}  ({KINDS[c.kind]})", name)
        i = self.connection.findData(select) if select else 0
        self.connection.setCurrentIndex(max(0, i))

    def _manage(self) -> None:
        from .connections_dialog import ConnectionsDialog

        dlg = ConnectionsDialog(self.store, self, select=self.connection_name())
        dlg.exec()
        self._fill_connections(dlg._current or self.connection_name())

    def browse_target(self) -> tuple[str, dict, str]:
        """``(protocol, storage options, start folder)`` for the bucket browser. Raises ValueError."""
        from ..core import browse

        try:
            extra = self.storage_options()
        except ValueError as exc:
            raise ValueError(f"Storage options: {exc}") from exc
        typed = self.url.text().strip()
        proto, path = browse.split_url(typed) if "://" in typed else ("", "")
        name = self.connection_name()
        if name and self.store is not None:
            conn = self.store.get(name)
            if proto and proto not in PROTOCOLS[conn.kind]:
                proto, path = "", ""  # typed URL is for another store: start at the connection's buckets
            proto = proto or PROTOCOLS[conn.kind][0]
            opts = merge_options(self.store.storage_options(name), extra)
        else:
            if not proto or proto in ("file", "local"):
                raise ValueError("Pick a saved connection to browse, or type an s3://, gs:// or abfs:// URL "
                                 "(credentials then come from your environment).")
            opts = extra
        return proto, opts, browse.start_folder(path)

    def browse(self) -> None:
        from .bucket_browser import BucketBrowserDialog

        try:
            proto, opts, start = self.browse_target()
        except Exception as exc:  # noqa: BLE001 - e.g. a secret that can't be read from the keychain
            self.error.setText(str(exc))
            return
        self.error.setText("")
        dlg = BucketBrowserDialog(proto, opts, start, self.connection_name() or "", self)
        self._browser = dlg  # for tests
        if dlg.exec() and dlg.selected_url:
            self.url.setText(dlg.selected_url)

    def connection_name(self) -> str | None:
        return self.connection.currentData()

    def as_of_value(self):
        return self.as_of.text().strip() or None

    def storage_options(self) -> dict:
        text = self.options.toPlainText().strip()
        return json.loads(text) if text else {}

    def _accept(self) -> None:
        url = self.url.text().strip()
        if not url:
            self.error.setText("Enter a URL or path.")
            return
        try:
            opts = self.storage_options()
            if not isinstance(opts, dict):
                raise ValueError("must be a JSON object")
        except ValueError as exc:
            self.error.setText(f"Storage options: {exc}")
            return
        if self.as_of_value():
            from ..core.tables import parse_as_of

            try:
                parse_as_of(self.as_of_value())
            except ValueError as exc:
                self.error.setText(str(exc))
                return
        name = self.connection_name()
        if name and self.store is not None and "://" in url and not self.store.get(name).serves(url):
            kind = self.store.get(name).kind
            self.error.setText(f"'{name}' is a {KINDS[kind]} connection; it can't open {url.split('://')[0]}:// URLs.")
            return
        self.accept()
