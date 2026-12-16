"""Manage saved connections (MinIO, S3, GCS, Azure): add, edit, test and delete."""

from __future__ import annotations

from PySide6.QtCore import QThreadPool
from PySide6.QtWidgets import (
    QCheckBox,
    QComboBox,
    QDialog,
    QDialogButtonBox,
    QFileDialog,
    QFormLayout,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QListWidget,
    QMessageBox,
    QPushButton,
    QVBoxLayout,
    QWidget,
)

from ..core.connections import (
    ENV_PREFIX,
    FIELDS,
    KINDS,
    PROTOCOLS,
    Connection,
    ConnectionStore,
    check_connection,
    secret_fields,
    storage_options,
)
from .workers import Task

SAVED_HINT = "saved: type to replace, or env:NAME"
EMPTY_HINT = "type it, or env:NAME to read an environment variable"


class ConnectionsDialog(QDialog):
    """List of connections on the left, the selected one's settings on the right."""

    def __init__(self, store: ConnectionStore, parent=None, select: str | None = None):
        super().__init__(parent)
        self.setWindowTitle("Connections")
        self.store = store
        self._current: str | None = None  # name of the connection being edited (None: new)
        self._widgets: dict[str, QWidget] = {}
        self._cleared: set[str] = set()
        self._task: Task | None = None

        self.list = QListWidget()
        self.list.currentTextChanged.connect(self._select)
        btn_new = QPushButton("New")
        btn_new.clicked.connect(self.new_connection)
        btn_dup = QPushButton("Duplicate")
        btn_dup.clicked.connect(self._duplicate)
        self.btn_delete = QPushButton("Delete")
        self.btn_delete.clicked.connect(self._delete)
        left = QVBoxLayout()
        left.addWidget(self.list, 1)
        row = QHBoxLayout()
        for b in (btn_new, btn_dup, self.btn_delete):
            row.addWidget(b)
        left.addLayout(row)

        self.name = QLineEdit(placeholderText="e.g. minio-docker")
        self.kind = QComboBox()
        for k, label in KINDS.items():
            self.kind.addItem(label, k)
        self.kind.currentIndexChanged.connect(lambda _: self._build_form({}))
        head = QFormLayout()
        head.addRow("Name", self.name)
        head.addRow("Type", self.kind)
        self.form_host = QWidget()
        self.form = QFormLayout(self.form_host)
        self.form.setContentsMargins(0, 0, 0, 0)

        self.test_path = QLineEdit(placeholderText="optional: bucket or bucket/folder to list")
        self.btn_test = QPushButton("Test connection")
        self.btn_test.clicked.connect(self.test)
        trow = QHBoxLayout()
        trow.addWidget(self.test_path, 1)
        trow.addWidget(self.btn_test)
        self.result = QLabel(wordWrap=True)
        self.btn_save = QPushButton("Save")
        self.btn_save.clicked.connect(self.save)

        sec = self.store.secrets
        keychain = QLabel(
            f"Secrets are kept in your system keychain ({sec.backend_name}), never in the settings file."
            if sec.persistent else
            "No system keychain found: typed secrets are kept only until you quit. "
            "Use env:NAME to read a secret from an environment variable instead.",
            wordWrap=True,
        )
        keychain.setStyleSheet("color: gray")

        right = QVBoxLayout()
        right.addLayout(head)
        right.addWidget(self.form_host)
        right.addLayout(trow)
        right.addWidget(self.result)
        right.addStretch(1)
        right.addWidget(keychain)
        srow = QHBoxLayout()
        srow.addStretch(1)
        srow.addWidget(self.btn_save)
        right.addLayout(srow)

        body = QHBoxLayout()
        body.addLayout(left, 1)
        body.addLayout(right, 3)
        close = QDialogButtonBox(QDialogButtonBox.Close)
        close.rejected.connect(self.reject)
        close.accepted.connect(self.accept)
        lay = QVBoxLayout(self)
        lay.addLayout(body)
        lay.addWidget(close)
        self.resize(820, 520)

        self._refresh_list(select)
        if not self.store.names():
            self.new_connection()

    # ------------------------------------------------------------------ list
    def _refresh_list(self, select: str | None = None) -> None:
        self.list.blockSignals(True)
        self.list.clear()
        self.list.addItems(self.store.names())
        self.list.blockSignals(False)
        names = self.store.names()
        if select in names:
            self.list.setCurrentRow(names.index(select))
        elif names:
            self.list.setCurrentRow(0)
        self._select(self.list.currentItem().text() if self.list.currentItem() else "")

    def _select(self, name: str) -> None:
        conn = self.store.get(name) if name else None
        self._current = conn.name if conn else None
        self.btn_delete.setEnabled(conn is not None)
        self.result.clear()
        if conn is None:
            return
        self.name.setText(conn.name)
        self.kind.blockSignals(True)
        self.kind.setCurrentIndex(self.kind.findData(conn.kind))
        self.kind.blockSignals(False)
        self._build_form(conn.settings, conn)

    def new_connection(self, kind: str = "minio") -> None:
        self.list.clearSelection()
        self._current = None
        self.btn_delete.setEnabled(False)
        base, n = "minio-docker" if kind == "minio" else f"my-{kind}", 1
        name = base
        while name in self.store:
            n += 1
            name = f"{base}-{n}"
        self.name.setText(name)
        self.kind.blockSignals(True)
        self.kind.setCurrentIndex(self.kind.findData(kind))
        self.kind.blockSignals(False)
        self._build_form({})
        self.result.setText("New connection: fill it in, then Test and Save.")

    def _duplicate(self) -> None:
        conn = self._collect()
        if conn is None:
            return
        self._current = None
        self.name.setText(conn.name + "-copy")
        self.btn_delete.setEnabled(False)
        self.result.setText("Copy: secrets are not copied. Enter them, then Save.")

    def _delete(self) -> None:
        if not self._current:
            return
        if QMessageBox.question(self, "Delete connection",
                                f"Delete '{self._current}' and its saved secrets?") != QMessageBox.Yes:
            return
        self.store.delete(self._current)
        self._refresh_list()
        if not self.store.names():
            self.new_connection()

    # ------------------------------------------------------------------ form
    @property
    def current_kind(self) -> str:
        return self.kind.currentData()

    def _build_form(self, settings: dict, conn: Connection | None = None) -> None:
        while self.form.rowCount():
            self.form.removeRow(0)
        self._widgets = {}
        self._cleared = set()
        for f in FIELDS[self.current_kind]:
            val = settings.get(f.key, f.default)
            if f.kind == "bool":
                w = QCheckBox(f.label)
                w.setChecked(bool(val))
                label = ""
            elif f.kind == "secret":
                w = QLineEdit()
                env_ref = isinstance(val, str) and val.startswith(ENV_PREFIX)
                if env_ref:
                    w.setText(val)
                else:
                    w.setEchoMode(QLineEdit.Password)
                    saved = conn is not None and self.store.has_secret(conn, f.key)
                    w.setPlaceholderText(SAVED_HINT if saved else EMPTY_HINT)
                w.textEdited.connect(lambda t, w=w: w.setEchoMode(
                    QLineEdit.Normal if t.startswith(ENV_PREFIX) else QLineEdit.Password))
                label = f.label
            elif f.kind == "file":
                w = QLineEdit(str(val or ""))
                label = f.label
            else:
                w = QLineEdit(str(val or ""))
                label = f.label
            if f.help:
                w.setToolTip(f.help)
            self._widgets[f.key] = w
            if f.kind == "file":
                row = QWidget()
                hl = QHBoxLayout(row)
                hl.setContentsMargins(0, 0, 0, 0)
                hl.addWidget(w, 1)
                b = QPushButton("Browse…")
                b.clicked.connect(lambda _=False, w=w: self._browse(w))
                hl.addWidget(b)
                self.form.addRow(label, row)
            elif f.kind == "secret" and conn is not None and self.store.has_secret(conn, f.key):
                row = QWidget()
                hl = QHBoxLayout(row)
                hl.setContentsMargins(0, 0, 0, 0)
                hl.addWidget(w, 1)
                b = QPushButton("Forget")
                b.setToolTip("Remove the saved value when you Save")
                b.clicked.connect(lambda _=False, k=f.key, w=w: self._forget(k, w))
                hl.addWidget(b)
                self.form.addRow(label, row)
            else:
                self.form.addRow(label, w)
        if self.current_kind == "minio":
            hint = QLabel("MinIO in Docker on this computer: endpoint localhost:9000, HTTPS off, path-style on. "
                          "Open files as s3://bucket/path.")
            hint.setWordWrap(True)
            hint.setStyleSheet("color: gray")
            self.form.addRow(hint)

    def _forget(self, key: str, w: QLineEdit) -> None:
        self._cleared.add(key)
        w.clear()
        w.setPlaceholderText("will be removed when you Save")

    def _browse(self, w: QLineEdit) -> None:
        path, _ = QFileDialog.getOpenFileName(self, "Service account key", w.text(), "JSON (*.json);;All files (*)")
        if path:
            w.setText(path)

    def _collect(self) -> Connection | None:
        """The form as a Connection (settings only; secrets come from :meth:`_secrets`)."""
        settings = {}
        for f in FIELDS[self.current_kind]:
            w = self._widgets[f.key]
            if f.kind == "secret":
                continue
            settings[f.key] = w.isChecked() if f.kind == "bool" else w.text().strip()
        try:
            return Connection(self.name.text().strip(), self.current_kind, settings)
        except ValueError as exc:
            self.result.setText(str(exc))
            return None

    def _secrets(self) -> dict[str, str | None]:
        """Typed secrets: a value, ``""`` to forget, or ``None`` to keep what is stored."""
        out: dict[str, str | None] = {}
        for key in secret_fields(self.current_kind):
            text = self._widgets[key].text().strip()
            out[key] = text if text else ("" if key in self._cleared else None)
        return out

    def set_field(self, key: str, value) -> None:
        """Fill a field programmatically (used by tests)."""
        w = self._widgets[key]
        if isinstance(w, QCheckBox):
            w.setChecked(bool(value))
        else:
            w.setText(str(value))

    # ---------------------------------------------------------------- actions
    def save(self) -> bool:
        conn = self._collect()
        if conn is None:
            return False
        if conn.name != self._current and conn.name in self.store:
            self.result.setText(f"There is already a connection called '{conn.name}'.")
            return False
        self.store.save(conn, self._secrets(), old_name=self._current)
        self._refresh_list(conn.name)
        self.result.setText(f"Saved '{conn.name}'.")
        return True

    def options_from_form(self) -> tuple[dict, str]:
        conn = self._collect()
        if conn is None:
            raise ValueError(self.result.text())
        typed = self._secrets()
        secrets = {}
        stored = self.store.get(self._current) if self._current else None
        for key, v in typed.items():
            if v is None and stored is not None:
                v = self.store.secret(stored, key)
            elif v and v.startswith(ENV_PREFIX):
                v = self.store.secret(Connection(conn.name, conn.kind, {key: v}), key)
            secrets[key] = v or None
        return storage_options(conn, secrets), PROTOCOLS[conn.kind][0]

    def test(self) -> None:
        try:
            opts, proto = self.options_from_form()
        except Exception as exc:  # noqa: BLE001
            self.result.setText(f"✗ {exc}")
            return
        path = self.test_path.text().strip()
        if "://" in path:
            path = path.split("://", 1)[1]
        self.btn_test.setEnabled(False)
        self.result.setText("Connecting…")
        self._task = Task(check_connection, opts, proto, path)
        self._task.signals.finished.connect(self._tested)
        self._task.signals.failed.connect(lambda m: self._tested(None, m))
        QThreadPool.globalInstance().start(self._task)

    def _tested(self, msg: str | None, error: str = "") -> None:
        self.btn_test.setEnabled(True)
        if msg is not None:
            self.result.setText("✓ " + msg)
            return
        first = error.strip().splitlines()[0] if error.strip() else "error"
        hint = ""
        low = error.lower()
        if "connect" in low or "endpoint" in low or "timeout" in low:
            hint = (" Is the server running and is the endpoint the S3 API port (9000, not the 9001 console)? "
                    "From inside another container use the container name, e.g. minio:9000.")
        elif "accessdenied" in low or "signature" in low or "invalidaccesskeyid" in low or "forbidden" in low:
            hint = " Check the access key and secret key."
        self.result.setText(f"✗ {first}{hint}")
