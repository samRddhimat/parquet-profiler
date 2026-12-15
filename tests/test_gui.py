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


def wait_until(app, cond, secs=15):
    end = time.time() + secs
    while time.time() < end:
        app.processEvents()
        if cond():
            return True
        time.sleep(0.01)
    return False


def load_rows(app, m, rows):
    for r in rows:
        m.data(m.index(r, 0))
    m.wait_idle()
    pump(app, 0.1)


def test_filter_sort_export(app, sample_path, tmp_path):
    import pyarrow.parquet as pq

    from parquet_profiler.ui.main_window import MainWindow

    w = MainWindow(block_size=1000, cache_blocks=4)
    w.show()
    assert w.open_path(sample_path)
    m = w.model

    # filter through the bar (Enter in the box)
    w.filter_bar.edit.setText("id >= 6000")
    w.filter_bar.edit.returnPressed.emit()
    assert wait_until(app, lambda: m.is_view)
    assert m.rowCount() == 234
    load_rows(app, m, [0, 233])
    assert m.data(m.index(0, 0)) == "6000"
    assert m.headerData(5, Qt.Vertical) == "6005"  # original file row in the row header
    assert "234 of 6,234 rows" in w.filter_bar.info.text()

    # click the "id" header: ascending, then descending
    w._header_clicked(0)
    assert wait_until(app, lambda: w.spec.sort and w.spec.sort[0].ascending)
    w._header_clicked(0)
    assert wait_until(app, lambda: w.spec.sort and not w.spec.sort[0].ascending)
    load_rows(app, m, [0])
    assert m.data(m.index(0, 0)) == "6233"
    assert w.table.horizontalHeader().isSortIndicatorShown()
    assert w.spec.clean_where == "id >= 6000"  # sorting keeps the filter

    # export the view (sorted, filtered, shown columns)
    out = tmp_path / "view.parquet"
    w.export_to(str(out), "parquet")
    assert wait_until(app, lambda: not w._exporting)
    t = pq.read_table(out)
    assert t.num_rows == 234 and t["id"][0].as_py() == 6233
    assert "Exported 234 rows" in w.filter_bar.info.text()

    # changing columns re-applies filter and sort
    w.set_columns(["id", "amount"])
    assert wait_until(app, lambda: m.is_view and m.columnCount() == 2)
    assert m.rowCount() == 234

    # a broken filter shows an error and keeps the current view
    w.apply_filter("amount >")
    assert wait_until(app, lambda: "error" in w.filter_bar.info.text().lower())
    assert m.rowCount() == 234

    # third click on the header removes the sort; clear removes the filter
    w._header_clicked(0)
    assert wait_until(app, lambda: not w.spec.sort and m.is_view)
    w.clear_view()
    assert not m.is_view and m.rowCount() == 6234
    assert not w.table.horizontalHeader().isSortIndicatorShown()
    w.close()


def test_type_colors_in_table_and_schema(app, sample_path):
    from PySide6.QtGui import QIcon

    from parquet_profiler.ui import type_colors
    from parquet_profiler.ui.main_window import MainWindow

    w = MainWindow(block_size=1000)
    assert w.open_path(sample_path)
    m = w.model
    cats = [m.category(i) for i in range(m.columnCount())]
    assert cats[:7] == ["number", "text", "text", "number", "number", "boolean", "datetime"]
    assert cats[7:9] == ["nested", "nested"]
    assert isinstance(m.headerData(0, Qt.Horizontal, Qt.DecorationRole), QIcon)
    assert "(Number)" in m.headerData(0, Qt.Horizontal, Qt.ToolTipRole)
    bg = m.data(m.index(0, 6), Qt.BackgroundRole)
    assert bg is not None and bg.color().alpha() > 0
    w.act_color_cells.setChecked(False)
    w._toggle_color_cells(False)
    assert m.data(m.index(0, 6), Qt.BackgroundRole) is None
    w._toggle_color_cells(True)
    top = w.schema_panel.tree.topLevelItem(0)
    assert not top.icon(0).isNull() and top.toolTip(0) == "Number"
    assert w.column_picker.list.item(6).toolTip().endswith("(Date/time)")
    # switching to a dark palette re-colors without errors
    from PySide6.QtGui import QColor, QPalette

    old = app.palette()
    dark = QPalette(old)
    dark.setColor(QPalette.Base, QColor("#1e1e1e"))
    app.setPalette(dark)
    pump(app, 0.1)
    assert type_colors.is_dark()
    assert m.data(m.index(0, 0), Qt.BackgroundRole).color().alpha() == type_colors.TINT_ALPHA[True]
    app.setPalette(old)
    pump(app, 0.1)
    w.close()


def test_cancel_and_close_while_running(app, sample_path):
    from parquet_profiler.ui.main_window import MainWindow

    w = MainWindow(block_size=1000)
    assert w.open_path(sample_path)
    w.apply_filter("amount > 10")
    w.cancel_jobs()  # may finish before the cancel lands; either way the UI is idle afterwards
    assert not w.filter_bar.progress.isVisible()
    w.apply_filter("amount > 10")
    tmp = w.engine.tmpdir
    w.close_file()  # closing mid-run must not crash or leak the temp folder
    import os

    assert not os.path.exists(tmp)
    pump(app, 0.2)
    w.close()


def test_deep_profile_panel_with_filter(app, sample_path):
    from parquet_profiler.ui.main_window import MainWindow

    w = MainWindow(block_size=1000)
    w.show()
    assert w.open_path(sample_path)
    sp = w.stats_panel
    # footer table: quick flags with no data read
    flags_col = sp.footer.columnCount() - 1
    texts = {sp.footer.item(r, 0).text(): sp.footer.item(r, flags_col).text() for r in range(sp.footer.rowCount())}
    assert texts["always_null"] == "All null" and texts["constant"] == "Constant"
    assert not sp.use_filter.isEnabled()

    # whole-file profile: histogram, top values (+ "all other values" row) and flags
    sp.combo.setCurrentIndex(sp.combo.findData("amount"))
    sp.run_profile()
    assert wait_until(app, lambda: not sp.running and sp.last_profile is not None)
    prof = sp.last_profile
    assert prof.column == "amount" and not prof.where
    assert sp.hist.hist is prof.histogram and sp.hist.hist.total == prof.metrics["Non-null"]
    assert "rows" in sp.hist.bin_tooltip(0)
    assert sp.top.rowCount() == len(prof.top_values) + 1
    assert sp.flags.count() >= 1
    sp.hist.resize(400, 160)
    sp.hist.grab()  # paints without errors

    # a filter in the bar is offered to the profile
    w.apply_filter("category = 'books'")
    assert wait_until(app, lambda: w.model.is_view)
    assert sp.use_filter.isEnabled() and sp.where == "category = 'books'"
    sp.run_profile()
    assert wait_until(app, lambda: not sp.running and sp.last_profile.where)
    assert sp.last_profile.metrics["Rows"] == w.model.rows.num_rows
    assert "rows matching" in sp.state.text()
    # unticking the box profiles the whole file again
    sp.use_filter.setChecked(False)
    sp.run_profile()
    assert wait_until(app, lambda: not sp.running and not sp.last_profile.where)
    assert sp.last_profile.metrics["Rows"] == 6234
    w.clear_view()
    assert not sp.use_filter.isEnabled()

    # footer-only answer
    sp.combo.setCurrentIndex(sp.combo.findData("always_null"))
    sp.run_profile()
    assert wait_until(app, lambda: not sp.running and sp.last_profile.column == "always_null")
    assert sp.last_profile.from_footer and "no data read" in sp.state.text()
    assert sp.flags.item(0).text().startswith("Warning: All null")
    w.close()


def test_save_report_and_cancel(app, sample_path, tmp_path):
    from parquet_profiler.ui.main_window import MainWindow

    w = MainWindow(block_size=1000)
    assert w.open_path(sample_path)
    w.set_columns(["id", "amount", "created_at", "always_null"])
    out = tmp_path / "report.html"
    done = []
    w.stats_panel.reportFinished.connect(done.append)
    w.save_report(str(out))
    assert w.stats_panel.running and not w.stats_panel.btn_report.isEnabled()
    assert wait_until(app, lambda: done)
    text = out.read_text(encoding="utf-8")
    assert text.count('<section class="col"') == 4 and "created_at" in text and "customer" not in text
    assert "Saved the profile report" in w.stats_panel.state.text()

    # cancelling a report leaves the panel idle and writes nothing
    out2 = tmp_path / "cancelled.html"
    w.save_report(str(out2))
    w.stats_panel.cancel()
    assert wait_until(app, lambda: not w.stats_panel.running)
    assert w.stats_panel.btn_run.isEnabled()
    if not out2.exists():
        assert "Cancelled" in w.stats_panel.state.text()
    w.close()


def test_row_group_panel(app, sample_path):
    from parquet_profiler.ui.main_window import MainWindow
    from parquet_profiler.ui.row_group_panel import BASE_HEADERS, SORT_ROLE

    w = MainWindow(block_size=1000)
    w.show()
    assert w.open_path(sample_path)
    rg = w.row_group_panel
    w.act_row_groups.trigger()
    w.act_row_groups.trigger()
    assert w.row_groups_dock.isVisible()
    t = rg.table
    assert t.rowCount() == 3 and t.columnCount() == len(BASE_HEADERS)
    assert [t.item(r, 2).text() for r in range(3)] == ["2,500", "2,500", "1,234"]
    rg.combo.setCurrentIndex(rg.combo.findData("id"))
    assert (t.item(1, 6).text(), t.item(1, 7).text()) == ("2500", "4999")  # footer min/max
    assert "3 row groups" in rg.info.text()

    # exact scan in the background
    rg.scan()
    assert wait_until(app, lambda: not rg.running and rg.last_scan is not None)
    assert t.columnCount() == len(BASE_HEADERS) + 5
    assert [d["Rows"] for d in rg.last_scan] == [2500, 2500, 1234]

    # with a filter: matching rows per group
    w.apply_filter("id >= 4000")
    assert wait_until(app, lambda: w.model.is_view)
    assert rg.use_filter.isEnabled()
    rg.scan()
    assert wait_until(app, lambda: not rg.running and rg.last_scan and rg.last_scan[0]["Rows"] == 0)
    assert [d["Rows"] for d in rg.last_scan] == [0, 1000, 1234]
    assert t.horizontalHeaderItem(len(BASE_HEADERS)).text() == "Matching rows"
    assert "2,234 rows match" in rg.info.text()

    # a struct leaf scans through the struct
    rg.combo.setCurrentIndex(rg.combo.findData("address.city"))
    rg.use_filter.setChecked(False)
    rg.scan()
    assert wait_until(app, lambda: not rg.running and rg.last_scan is not None)
    assert 7 <= rg.last_scan[0]["Distinct (approx.)"] <= 9  # 8 cities; HyperLogLog may be off by one

    # double-click jumps to the group's first row (after clearing the filter)
    w.clear_view()
    row = next(r for r in range(t.rowCount()) if t.item(r, 0).data(SORT_ROLE) == 2)
    rg._double_clicked(row, 0)
    assert w.table.currentIndex().row() == w.model.view_row(5000)
    w.close()


def test_key_skew_panel(app, sample_path, tmp_path):
    from parquet_profiler.ui.main_window import MainWindow

    w = MainWindow(block_size=1000)
    w.show()
    assert w.open_path(sample_path)
    sk = w.skew_panel
    assert not sk.btn_run.isEnabled()  # nothing ticked yet

    # Ctrl+K with the "category" column selected ticks it and runs
    w.table.setCurrentIndex(w.model.index(0, w.model.columns.index("category")))
    w.act_skew.trigger()
    assert w.skew_dock.isVisible() and sk.key == ["category"]
    assert wait_until(app, lambda: not sk.running and sk.last_result is not None)
    res = sk.last_result
    assert res.keys == 6 and sk.top.rowCount() == 6
    assert sk.summary.item(1, 1).text() == "6"  # distinct keys
    assert any("parallel" in sk.flags.item(i).text() for i in range(sk.flags.count()))

    # composite key on filtered rows
    sk.set_key(["category", "is_member"])
    assert sk.key_label.text() == "Key: category + is_member"
    w.apply_filter("amount > 100")
    assert wait_until(app, lambda: w.model.is_view)
    assert sk.use_filter.isEnabled()
    sk.run()
    assert wait_until(app, lambda: not sk.running and sk.last_result.where)
    assert sk.last_result.rows == w.model.rows.num_rows
    assert sk.top.columnCount() == 2 + 3 and sk.top.horizontalHeaderItem(1).text() == "is_member"

    # the report includes the latest key skew check
    out = tmp_path / "r.html"
    done = []
    w.stats_panel.reportFinished.connect(done.append)
    w.save_report(str(out))
    assert wait_until(app, lambda: done)
    assert "Key: category + is_member" in out.read_text(encoding="utf-8")

    # cancel leaves the panel idle; closing the file clears the result
    sk.run()
    sk.cancel()
    assert wait_until(app, lambda: not sk.running)
    w.close_file()
    assert sk.last_result is None and sk.columns.count() == 0
    w.close()


def test_about_box_text(app):
    from parquet_profiler import __version__
    from parquet_profiler.ui.main_window import ABOUT_THANKS, MainWindow

    text = MainWindow.about_text()
    assert f"Parquet Profiler {__version__}" in text and "Apache License, Version 2.0" in text
    assert ABOUT_THANKS == "Thanks to all the Gurus who made me what I'm now."
    assert text.endswith(f"<p><i>{ABOUT_THANKS}</i></p>")  # the very last line
