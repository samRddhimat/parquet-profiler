"""Small helpers to run functions on a QThreadPool and get the result back on the GUI thread."""

from __future__ import annotations

import traceback
from typing import Any, Callable

from PySide6.QtCore import QObject, QRunnable, Signal


class _Signals(QObject):
    finished = Signal(object)  # result
    failed = Signal(str)  # error text


class Task(QRunnable):
    """Run ``fn(*args)`` in a worker thread. Connect to ``task.signals.finished/failed``."""

    def __init__(self, fn: Callable[..., Any], *args: Any):
        super().__init__()
        self.fn, self.args = fn, args
        self.signals = _Signals()
        # Keep the Python object (and its signals) alive until the caller drops it.
        self.setAutoDelete(False)

    def run(self) -> None:  # noqa: D401 - Qt API
        try:
            result = self.fn(*self.args)
        except Exception as exc:  # noqa: BLE001
            self.signals.failed.emit(f"{exc}\n\n{traceback.format_exc(limit=3)}")
        else:
            self.signals.finished.emit(result)
