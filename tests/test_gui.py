import time

import pytest

pytest.importorskip("PySide6")

from PySide6.QtCore import Qt, QThreadPool  # noqa: E402
from PySide6.QtWidgets import QApplication  # noqa: E402


@pytest.fixture(scope="module")
def app():
    return QApplication.instance() or QApplication([])


def pump(app, secs=0.3):
    end = time.time() + secs
    while time.time() < end:
        app.processEvents()
        time.sleep(0.01)


def test_window_loads_lazily(app, sample_path):
    from parquet_profiler.ui.main_window import MainWindow
    from parquet_profiler.ui.table_model import LOADING

    w = MainWindow(block_size=1000, cache_blocks=4)
    w.show()
    assert w.open_path(sample_path)
    m = w.model
    assert m.rowCount() == 6234
    # first request returns a placeholder and loads in the background
    first = m.data(m.index(6000, 0))
    m.wait_idle()
    pump(app)
    assert first == LOADING or first == "6000"
    assert m.data(m.index(6000, 0)) == "6000"
    assert w.reader.cache_info[0] <= 4

    # toggling the structure panel
    w.act_schema.trigger()
    assert not w.schema_dock.isVisible()
    w.act_schema.trigger()
    assert w.schema_dock.isVisible()
    assert w.schema_panel.tree.topLevelItemCount() == len(w.reader.all_columns)

    # column picker
    w.set_columns(["id", "amount"])
    assert m.columnCount() == 2
    assert m.headerData(1, Qt.Horizontal) == "amount"

    # background profile
    sp = w.stats_panel
    sp.combo.setCurrentIndex(sp.combo.findData("id"))
    sp.run_profile()
    QThreadPool.globalInstance().waitForDone(10000)
    pump(app)
    assert sp.metrics.rowCount() > 0
    w.close()


def test_row_window_for_huge_files(app, sample_path, monkeypatch):
    from parquet_profiler.ui import table_model
    from parquet_profiler.ui.main_window import MainWindow

    monkeypatch.setattr(table_model, "WINDOW_ROWS", 1000)
    w = MainWindow(block_size=500)
    assert w.open_path(sample_path)
    m = w.model
    assert m.is_windowed and m.rowCount() == 1000
    w.goto_row(5000)
    assert m.row_offset == 4500
    assert m.headerData(500, Qt.Vertical) == "5000"
    m.data(m.index(500, 0))
    m.wait_idle()
    pump(app)
    assert m.data(m.index(500, 0)) == "5000"
    w.goto_row(6233)  # clamped to the end of the file
    assert m.row_offset + m.rowCount() == 6234
    w.close()
