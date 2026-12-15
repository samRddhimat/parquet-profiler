"""Dialog for opening a file by URL (s3://, gs://, abfs://, https://, or a path) with optional fsspec options."""

from __future__ import annotations

import json

from PySide6.QtWidgets import (
    QDialog,
    QDialogButtonBox,
    QFormLayout,
    QLabel,
    QLineEdit,
    QPlainTextEdit,
    QVBoxLayout,
)

HELP = (
    "Examples:\n"
    "  s3://my-bucket/path/file.parquet\n"
    "  gs://my-bucket/file.parquet\n"
    "  abfs://container@account.dfs.core.windows.net/file.parquet\n"
    "  https://example.com/data/file.parquet\n"
    "  /mnt/container-volume/file.parquet\n\n"
    "Credentials normally come from your environment (AWS profile, gcloud, az login).\n"
    "Storage options are passed to fsspec as JSON, e.g. {\"anon\": true} or {\"profile\": \"dev\"}."
)


class OpenUrlDialog(QDialog):
    def __init__(self, parent=None, url: str = "", options: str = ""):
        super().__init__(parent)
        self.setWindowTitle("Open Parquet from URL")
        self.url = QLineEdit(url, placeholderText="s3://bucket/key.parquet")
        self.options = QPlainTextEdit(options)
        self.options.setPlaceholderText('{"anon": true}')
        self.options.setFixedHeight(70)
        self.error = QLabel()
        self.error.setStyleSheet("color: #c0392b")

        form = QFormLayout()
        form.addRow("URL or path", self.url)
        form.addRow("Storage options (JSON)", self.options)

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
        self.resize(560, 0)

    def storage_options(self) -> dict:
        text = self.options.toPlainText().strip()
        return json.loads(text) if text else {}

    def _accept(self) -> None:
        if not self.url.text().strip():
            self.error.setText("Enter a URL or path.")
            return
        try:
            opts = self.storage_options()
            if not isinstance(opts, dict):
                raise ValueError("must be a JSON object")
        except ValueError as exc:
            self.error.setText(f"Storage options: {exc}")
            return
        self.accept()
