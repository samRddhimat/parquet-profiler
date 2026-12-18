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


# ------------------------------------------------------------------ v0.5
@pytest.fixture
def conn_store(tmp_path):
    from parquet_profiler.core.connections import ConnectionStore, SecretStore

    class Kr:
        def __init__(self):
            self.d = {}

        def get_password(self, s, u):
            return self.d.get((s, u))

        def set_password(self, s, u, v):
            self.d[(s, u)] = v

        def delete_password(self, s, u):
            self.d.pop((s, u), None)

    return ConnectionStore(str(tmp_path / "connections.json"), SecretStore(Kr()))


def _dataset(root):
    import pyarrow as pa
    import pyarrow.parquet as pq

    for year, ids in ((2023, range(0, 30)), (2024, range(30, 50))):
        d = root / f"year={year}"
        d.mkdir(parents=True)
        pq.write_table(pa.table({"id": list(ids)}), d / "part-0.parquet", row_group_size=10)
    return root


def test_open_folder_as_one_table(app, tmp_path, conn_store):
    from parquet_profiler.ui.main_window import MainWindow

    root = _dataset(tmp_path / "events")
    w = MainWindow(block_size=8, connections=conn_store)
    assert w.open_path(str(root))
    assert w.reader.num_rows == 50 and w.reader.num_files == 2
    assert w.model.headerData(1, Qt.Horizontal) == "year"
    assert "(2 files)" in w.windowTitle()
    w.model.data(w.model.index(45, 1))
    w.model.wait_idle()
    pump(app)
    assert w.model.data(w.model.index(45, 1)) == "2024"
    assert "2 files" in w.lbl_file.text()
    # filters on the partition column go through DuckDB
    w.apply_filter("year = 2024")
    QThreadPool.globalInstance().waitForDone(10000)
    pump(app)
    assert w.model.rows.num_rows == 20
    # row groups of both files, one after the other
    assert w.row_group_panel.table.rowCount() == 5
    assert "first of 2 files" in w.schema_panel.raw.toPlainText()
    w.close()


def test_recent_keeps_connection_not_secrets(app, tmp_path, conn_store, sample_path):
    from parquet_profiler.ui.main_window import MainWindow

    w = MainWindow(connections=conn_store)
    w.clear_recent()
    w._add_recent("s3://bucket/a.parquet", "minio-docker")
    w._add_recent(sample_path)
    w._add_recent("s3://bucket/a.parquet", "minio-docker")  # moves to the top, no duplicate
    assert w.recent() == [("s3://bucket/a.parquet", "minio-docker"), (sample_path, None)]
    w.settings.setValue("recent", [sample_path, *w.settings.value("recent")])  # old plain-text entry
    assert w.recent()[0] == (sample_path, None)
    w._fill_recent()
    labels = [a.text() for a in w.m_recent.actions()]
    assert any("[minio-docker] (connection deleted)" in t for t in labels)
    assert "Clear list" in labels
    w.clear_recent()
    assert w.recent() == []
    w.close()


def test_connections_dialog_saves_secrets_to_keychain(app, conn_store):
    from parquet_profiler.ui.connections_dialog import SAVED_HINT, ConnectionsDialog

    dlg = ConnectionsDialog(conn_store)
    assert dlg.current_kind == "minio" and dlg.name.text() == "minio-docker"  # starts a new one
    dlg.set_field("endpoint", "localhost:9000")
    dlg.set_field("access_key", "minioadmin")
    dlg.set_field("secret_key", "minioadmin-secret")
    assert dlg.save()
    assert conn_store.names() == ["minio-docker"]
    assert "minioadmin-secret" not in open(conn_store.path).read()
    opts = conn_store.storage_options("minio-docker")
    assert opts["endpoint_url"] == "http://localhost:9000" and opts["secret"] == "minioadmin-secret"
    # reopening shows the secret as saved, without revealing it
    dlg2 = ConnectionsDialog(conn_store, select="minio-docker")
    assert dlg2._widgets["secret_key"].text() == ""
    assert dlg2._widgets["secret_key"].placeholderText() == SAVED_HINT
    opts, proto = dlg2.options_from_form()
    assert proto == "s3" and opts["secret"] == "minioadmin-secret"
    dlg2.set_field("endpoint", "minio:9000")
    assert dlg2.save()
    assert conn_store.storage_options("minio-docker")["endpoint_url"] == "http://minio:9000"


def test_open_url_dialog_checks_connection_kind(app, conn_store):
    from parquet_profiler.core.connections import Connection
    from parquet_profiler.ui.open_dialog import OpenUrlDialog

    conn_store.save(Connection("m", "minio", {}))
    dlg = OpenUrlDialog(store=conn_store, url="gs://bucket/x.parquet", connection="m")
    assert dlg.connection_name() == "m"
    dlg._accept()
    assert "can't open gs://" in dlg.error.text()


def test_open_minio_through_saved_connection(app, conn_store, s3_endpoint, minio_bucket):
    from parquet_profiler.core.connections import Connection
    from parquet_profiler.ui.main_window import MainWindow

    endpoint, ak, sk = s3_endpoint
    _, bucket = minio_bucket
    conn_store.save(Connection("minio-docker", "minio", {"endpoint": endpoint}), {"access_key": ak, "secret_key": sk})
    w = MainWindow(connections=conn_store)
    assert w.open_path(f"s3://{bucket}/sales/", connection="minio-docker")
    assert w.reader.num_rows == 120 and w.reader.source.connection == "minio-docker"
    assert "[minio-docker]" in w.lbl_file.text()
    assert w.recent()[0] == (f"s3://{bucket}/sales/", "minio-docker")
    w.close()


def test_compare_schemas_dialog(app, tmp_path, sample_path, conn_store):
    import pyarrow as pa
    import pyarrow.parquet as pq

    from parquet_profiler.ui.main_window import MainWindow

    other = tmp_path / "other.parquet"
    pq.write_table(pa.table({"id": pa.array([1], pa.int32()), "brand_new": ["x"]}), other)
    w = MainWindow(connections=conn_store)
    assert w.open_path(sample_path)
    dlg = w.compare_dialog()
    assert dlg.paths["A"].text() == sample_path
    dlg.paths["B"].setText(str(other))
    dlg.compare()
    QThreadPool.globalInstance().waitForDone(10000)
    pump(app)
    statuses = {r.path: r.status for r in dlg.rows}
    assert statuses["brand_new"] == "only in B" and statuses["id"] == "type changed"
    dlg.only_diffs.setChecked(True)
    assert dlg.table.rowCount() == sum(r.differs for r in dlg.rows)
    assert "only in B" in dlg.as_text()
    dlg.close()
    w.close()


def test_cli_compare_and_list(tmp_path, sample_path, capsys):
    import pyarrow as pa
    import pyarrow.parquet as pq

    from parquet_profiler.app import main

    other = tmp_path / "o.parquet"
    pq.write_table(pa.table({"id": [1]}), other)
    assert main(["--compare", sample_path, sample_path]) == 0
    assert "Identical" in capsys.readouterr().out
    assert main(["--compare", sample_path, str(other), "--only-diffs"]) == 1
    assert "only in A" in capsys.readouterr().out
    assert main(["--list-connections"]) == 0


# ------------------------------------------------------------------ v0.6
def _drift_folder(root):
    import pyarrow as pa
    import pyarrow.parquet as pq

    root.mkdir(parents=True)
    pq.write_table(pa.table({"id": pa.array([1, 2], pa.int32()), "name": ["a", "b"]}), root / "p1.parquet")
    pq.write_table(pa.table({"id": pa.array([3], pa.int64()), "name": ["c"], "extra": [1.0]}), root / "p2.parquet")
    pq.write_table(pa.table({"id": pa.array([4], pa.int64()), "extra": [2.0]}), root / "p3.parquet")
    return root


def test_drift_warning_on_open_and_report(app, tmp_path, conn_store):
    from parquet_profiler.ui.main_window import MainWindow

    root = _drift_folder(tmp_path / "drift")
    w = MainWindow(connections=conn_store)
    assert w.open_path(str(root))
    assert not w.lbl_drift.isHidden()
    assert "3 schema versions" in w.lbl_drift.text() and "1 breaking" in w.lbl_drift.text()
    dlg = w.drift_dialog()
    assert dlg.path.text() == str(root)
    assert dlg.report is not None and dlg.changes.rowCount() == 3  # widened, added, dropped
    dlg.only_breaking.setChecked(True)
    assert dlg.changes.rowCount() == 1
    assert dlg.changes.item(0, 1).text() == "column dropped"
    assert dlg.changes.item(0, 5).text().endswith("p3.parquet")
    assert dlg.versions.rowCount() == 3
    dlg.order.setCurrentIndex(1)  # by modified time: re-ordered without reading again
    assert dlg.report.order == "mtime"
    dlg.close()
    w.close_file()
    assert w.lbl_drift.isHidden()
    w.close()


def test_unreadable_folder_offers_drift_report(app, tmp_path, conn_store):
    import pyarrow as pa
    import pyarrow.parquet as pq

    from parquet_profiler.ui.main_window import MainWindow

    bad = tmp_path / "bad"
    bad.mkdir()
    pq.write_table(pa.table({"x": [1]}), bad / "a.parquet")
    pq.write_table(pa.table({"x": ["one"]}), bad / "b.parquet")
    w = MainWindow(connections=conn_store)
    w._quiet = True
    assert not w.open_path(str(bad))
    QThreadPool.globalInstance().waitForDone(10000)
    pump(app)
    assert w._drift.report is not None
    assert w._drift.report.breaking[0].kind == "type changed"
    w._drift.close()
    w.close()


def test_cli_drift(tmp_path, capsys):
    from parquet_profiler.app import main

    root = _drift_folder(tmp_path / "d")
    assert main(["--drift", str(root), "--only-breaking"]) == 1
    out = capsys.readouterr().out
    assert "column dropped" in out and "p3.parquet" in out and "type widened" not in out


# ------------------------------------------------------------------ v0.7
def test_partitions_panel_filters_table(app, tmp_path, conn_store):
    from parquet_profiler.ui.main_window import MainWindow

    root = _dataset(tmp_path / "events")  # year=2023 (30 rows), year=2024 (20 rows)
    w = MainWindow(connections=conn_store)
    assert w.open_path(str(root))
    pp = w.partition_panel
    assert pp.table.rowCount() == 2 and "2 partition(s)" in pp.summary.text()
    pp.table.selectRow(0)
    assert pp.files.rowCount() == 1
    row_2024 = next(i for i in range(2) if pp.table.item(i, 0).text() == "2024")
    pp._double_clicked(row_2024, 0)
    QThreadPool.globalInstance().waitForDone(10000)
    pump(app)
    assert w.model.rows.num_rows == 20 and "year" in w.filter_bar.edit.text()
    pp.only_flagged.setChecked(True)
    pp.large.setValue(1)  # nothing is oversized; every tiny test file is "small" though
    assert pp.table.rowCount() == 2
    w.close()


def test_rules_panel_runs_and_shows_failing_rows(app, tmp_path, conn_store):
    import pyarrow as pa
    import pyarrow.parquet as pq

    from parquet_profiler.ui.main_window import MainWindow

    root = tmp_path / "r"
    (root / "d=1").mkdir(parents=True)
    (root / "d=2").mkdir()
    pq.write_table(pa.table({"id": [1, 2], "amount": [5.0, -2.0]}), root / "d=1" / "p.parquet")
    pq.write_table(pa.table({"id": [3, 3], "amount": [1.0, -4.0]}), root / "d=2" / "p.parquet")
    w = MainWindow(connections=conn_store)
    assert w.open_path(str(root))
    rp = w.rules_panel
    rp.set_rules("check amount > 0\nunique id\nrows >= 1")
    w.act_run_rules.trigger()
    QThreadPool.globalInstance().waitForDone(10000)
    pump(app)
    assert rp.report is not None and not rp.report.ok
    statuses = [rp.table.item(i, 0).text() for i in range(rp.table.rowCount())]
    assert statuses and set(statuses) == {"fail"}  # "Only problems" hides the passes
    # double-click the per-file failure of the check in d=2: the table shows that file's bad row
    row = next(i for i in range(rp.table.rowCount())
               if rp.table.item(i, 1).text() == "check amount > 0" and "d=2" in rp.table.item(i, 2).toolTip())
    rp._double_clicked(row, 0)
    QThreadPool.globalInstance().waitForDone(10000)
    pump(app)
    assert w.model.rows.num_rows == 1
    rp.only_problems.setChecked(False)
    assert rp.table.rowCount() == len(rp.report.results)
    assert w.settings.value("quality_rules").startswith("check amount")
    w.close()


def test_delta_table_history_and_time_travel(app, tmp_path, conn_store):
    deltalake = pytest.importorskip("deltalake")
    import pyarrow as pa

    from parquet_profiler.ui.main_window import MainWindow

    path = str(tmp_path / "dt")
    deltalake.write_deltalake(path, pa.table({"id": [1, 2]}))
    deltalake.write_deltalake(path, pa.table({"id": [3]}), mode="append")
    w = MainWindow(connections=conn_store)
    assert w.open_path(path)
    assert w.reader.num_rows == 3 and "Delta Lake version 1" in w.windowTitle()
    assert w.act_history.isEnabled()
    dlg = w.history_dialog()
    assert dlg.table.rowCount() == 2 and "latest" in dlg.table.item(0, 0).text()
    dlg._open_row(1)  # version 0
    assert w.reader.num_rows == 2 and "not the latest" in w.windowTitle()
    assert "Delta Lake version 0" in w.lbl_file.text()
    w.close()


def test_cli_rules_partitions_history(tmp_path, capsys, sample_path):
    from parquet_profiler.app import main

    rules = tmp_path / "q.rules"
    rules.write_text("not_null id\nrows >= 1\n")
    assert main([sample_path, "--rules", str(rules)]) == 0
    assert "all passed" in capsys.readouterr().out
    rules.write_text("rows >= 100000000\n")
    assert main([sample_path, "--rules", str(rules), "--only-problems"]) == 1
    assert "[FAIL] rows" in capsys.readouterr().out
    root = _dataset(tmp_path / "p")
    assert main([str(root), "--partitions"]) == 0
    assert "2 partition(s)" in capsys.readouterr().out
    assert main([str(root), "--history"]) == 2  # not a table


def test_one_tab_bar_per_dock_group(app, conn_store):
    from PySide6.QtWidgets import QTabBar

    from parquet_profiler.ui.main_window import MainWindow

    w = MainWindow(connections=conn_store)
    w.show()
    pump(app, 0.2)
    bars = [[b.tabText(i) for i in range(b.count())] for b in w.findChildren(QTabBar)
            if b.parent() is w and b.isVisible()]
    assert sorted(bars) == [["Statistics", "Row groups", "Key skew", "Partitions", "Quality rules", "Write advice",
                             "Personal data"],
                            ["Table structure", "Columns"]]
    w.close()


def test_write_advice_panel(app, tmp_path, conn_store):
    import pyarrow as pa
    import pyarrow.parquet as pq

    from parquet_profiler.core.advice import TOOLS
    from parquet_profiler.ui.main_window import MainWindow

    path = tmp_path / "plain.parquet"
    n = 20_000
    import random

    rnd = random.Random(3)
    cities = [rnd.choice(["Chennai", "Madurai", "Salem", "Tiruchirappalli"]) for _ in range(n)]
    pq.write_table(pa.table({"id": list(range(n)), "city": cities}), path,
                   compression="snappy", use_dictionary=False)
    w = MainWindow(connections=conn_store)
    w.show()
    assert w.open_path(str(path))
    ap = w.advice_panel
    assert ap.btn_run.isEnabled() and ap.advice is None
    w.act_advise.trigger()
    QThreadPool.globalInstance().waitForDone(20000)
    pump(app)
    assert w.advice_dock.isVisible()
    assert ap.advice is not None and not ap.running
    titles = [ap.tips.item(i).text() for i in range(ap.tips.count())]
    assert any("Dictionary encoding" in t for t in titles)
    assert titles[-1].startswith("⇒  Rewrite recipe")
    ap.tips.setCurrentRow(ap.tips.count() - 1)
    for i, tool in enumerate(TOOLS):
        ap.code_tabs.setCurrentIndex(i)
        assert ap.current_code() == ap.advice.recipe[tool]
    ap._copy_code()
    assert QApplication.clipboard().text() == ap.advice.recipe["Spark"]
    w.close_file()
    assert ap.tips.count() == 0 and not ap.btn_run.isEnabled()
    w.close()


def test_pii_panel_and_filter(app, tmp_path, conn_store):
    import pyarrow as pa
    import pyarrow.parquet as pq

    from parquet_profiler.ui.main_window import MainWindow

    path = tmp_path / "people.parquet"
    mails = [f"user{i}@example.com" if i % 4 else "n/a" for i in range(400)]
    pq.write_table(pa.table({"id": list(range(400)), "email": mails, "full_name": ["Ravi"] * 400}), path)
    w = MainWindow(connections=conn_store)
    w.show()
    assert w.open_path(str(path))
    pp = w.pii_panel
    w.act_pii.trigger()
    QThreadPool.globalInstance().waitForDone(20000)
    pump(app)
    assert w.pii_dock.isVisible() and pp.report is not None
    cols = [pp.table.item(i, 1).text() for i in range(pp.table.rowCount())]
    assert cols == ["email", "full_name"]
    assert "@example.com" in pp.table.item(0, 5).text() and "user1@" not in pp.table.item(0, 5).text()
    pp.show_low.setChecked(False)
    assert pp.table.rowCount() == 1
    pp._double_clicked(0, 0)
    QThreadPool.globalInstance().waitForDone(10000)
    pump(app)
    assert w.model.rows.num_rows == 300
    w.close()


def test_data_diff_dialog_and_history(app, tmp_path, conn_store):
    deltalake = pytest.importorskip("deltalake")
    import pyarrow as pa

    from parquet_profiler.ui.main_window import MainWindow

    path = str(tmp_path / "orders").replace("\\", "/")
    deltalake.write_deltalake(path, pa.table({"id": [1, 2, 3], "status": ["new"] * 3}))  # v0
    deltalake.DeltaTable(path).update(updates={"status": "'paid'"}, predicate="id = 2")  # v1
    w = MainWindow(connections=conn_store)
    assert w.open_path(path)
    hist = w.history_dialog()
    hist.table.selectRow(next(i for i in range(hist.table.rowCount()) if hist.table.item(i, 0).data(Qt.UserRole) == 0))
    hist.btn_compare.click()
    dlg = w._data_diff
    assert dlg.keys.text() == "id" and dlg.versions["A"].text() == "0" and dlg.versions["B"].text() == ""
    QThreadPool.globalInstance().waitForDone(20000)
    pump(app)
    assert dlg.diff is not None and dlg.diff.changed == 1
    assert dlg.tabs.tabText(0) == "Changed (1)"
    assert [dlg.changed_table.item(0, c).text() for c in range(4)] == ["id=2", "status", "new", "paid"]
    out = tmp_path / "diff.csv"
    dlg.export_to(str(out))
    assert out.exists() and "Saved every difference" in dlg.summary.text()
    dlg.keys.setText("status")
    dlg.compare()
    QThreadPool.globalInstance().waitForDone(20000)
    pump(app)
    assert dlg.summary.text().startswith("✗") and "not unique" in dlg.summary.text()
    dlg.close()
    w.close()


def _wait_listed(app, dlg, secs=10):
    end = time.time() + secs
    while time.time() < end:
        app.processEvents()
        if dlg.listing is not None and dlg.tree.topLevelItemCount() and not dlg._busy:
            pump(app, 0.2)  # let the table probe finish
            return
        if dlg.status.text().startswith("✗"):
            return
        time.sleep(0.01)


def test_bucket_browser_on_minio(app, conn_store, s3_endpoint, minio_bucket):
    from parquet_profiler.core.connections import Connection
    from parquet_profiler.ui.open_dialog import OpenUrlDialog
    from parquet_profiler.ui.bucket_browser import BucketBrowserDialog

    endpoint, ak, sk = s3_endpoint
    _, bucket = minio_bucket
    conn_store.save(Connection("browse-minio", "minio", {"endpoint": endpoint}), {"access_key": ak, "secret_key": sk})
    dlg = OpenUrlDialog(store=conn_store, url="", connection="browse-minio")
    proto, opts, start = dlg.browse_target()
    assert proto == "s3" and start == "" and opts["key"] == ak  # the connection's secret, from the keychain
    b = BucketBrowserDialog(proto, opts, start, "browse-minio")
    _wait_listed(app, b)
    names = [b.tree.topLevelItem(i).text(0) for i in range(b.tree.topLevelItemCount())]
    assert bucket in names
    # double-click the bucket, then the sales folder
    b._activated(b.tree.topLevelItem(names.index(bucket)))
    _wait_listed(app, b)
    assert b.location.text() == bucket
    rows = {b.tree.topLevelItem(i).text(0): b.tree.topLevelItem(i) for i in range(b.tree.topLevelItemCount())}
    assert rows["single.parquet"].text(1) == "Parquet file" and rows["sales"].text(1) == "Folder"
    b._activated(rows["sales"])
    _wait_listed(app, b)
    shown = [b.tree.topLevelItem(i).text(0) for i in range(b.tree.topLevelItemCount())]
    assert shown == ["year=2023", "year=2024"]  # _SUCCESS hidden
    b.show_hidden.setChecked(True)
    assert b.tree.topLevelItemCount() == 3
    b.filter.setText("2024")
    assert b.tree.topLevelItemCount() == 1
    # nothing selected: Open picks the folder you are in
    b.tree.clearSelection()
    b.choose()
    assert b.selected_url == f"s3://{bucket}/sales"
    # a typed URL starts the browser in its folder
    dlg.url.setText(f"s3://{bucket}/sales/year=2023/part-0.parquet")
    assert dlg.browse_target()[2] == f"{bucket}/sales/year=2023"
    # a bucket that doesn't exist shows a readable error
    bad = BucketBrowserDialog("s3", opts, "no-such-bucket-pp")
    _wait_listed(app, bad)
    assert bad.status.text().startswith("✗") and not bad.buttons.button(bad.buttons.StandardButton.Open).isEnabled()
    bad.reject()


def test_bucket_browser_marks_tables_and_opens_them(app, tmp_path, conn_store):
    import shutil
    from pathlib import Path

    from parquet_profiler.ui.bucket_browser import BucketBrowserDialog
    from parquet_profiler.ui.main_window import MainWindow
    from parquet_profiler.ui.open_dialog import OpenUrlDialog

    shutil.copytree(Path(__file__).parent / "fixtures" / "delta-dv-small", tmp_path / "lake" / "events")
    b = BucketBrowserDialog("file", {}, str(tmp_path / "lake"))
    _wait_listed(app, b)
    item = b.tree.topLevelItem(0)
    assert item.text(0) == "events" and item.text(1) == "Delta Lake table"
    b._activated(item)  # a table opens straight away instead of listing its files
    assert b.result() and b.selected_url == (tmp_path / "lake" / "events").as_posix()  # C:/... on Windows
    # the chosen table opens with its deletion vector applied
    w = MainWindow(connections=conn_store)
    assert w.open_path(b.selected_url)
    assert w.reader.num_rows == 8 and "2 deleted hidden" in w.lbl_file.text()
    assert "2 deleted rows hidden (1 deletion vector)" in w.filter_bar.info.text()
    w.close()
    # without a connection the browser needs a cloud URL
    dlg = OpenUrlDialog(store=conn_store, url="/local/path")
    with pytest.raises(ValueError, match="saved connection"):
        dlg.browse_target()
    dlg.browse()
    assert "saved connection" in dlg.error.text()
