import pyarrow as pa
import pytest

pytest.importorskip("PySide6")

from PySide6.QtGui import QColor, QPalette  # noqa: E402
from PySide6.QtWidgets import QApplication  # noqa: E402

from parquet_profiler.ui import type_colors as tc  # noqa: E402


@pytest.fixture(scope="module")
def app():
    return QApplication.instance() or QApplication([])


@pytest.mark.parametrize(
    "t, cat",
    [
        (pa.int8(), "number"), (pa.uint64(), "number"), (pa.float32(), "number"), (pa.decimal128(10, 2), "number"),
        (pa.string(), "text"), (pa.large_string(), "text"), (pa.dictionary(pa.int8(), pa.string()), "text"),
        (pa.timestamp("ms"), "datetime"), (pa.date32(), "datetime"), (pa.time64("us"), "datetime"),
        (pa.duration("s"), "datetime"),
        (pa.bool_(), "boolean"),
        (pa.binary(), "binary"), (pa.binary(16), "binary"),
        (pa.list_(pa.int32()), "nested"), (pa.struct([("a", pa.int8())]), "nested"),
        (pa.map_(pa.string(), pa.int32()), "nested"),
        (pa.null(), "other"),
    ],
)
def test_categories(t, cat):
    assert tc.type_category(t) == cat


def test_every_category_has_both_themes():
    keys = [k for k, _ in tc.CATEGORIES]
    assert set(keys) == set(tc.LIGHT) == set(tc.DARK)
    assert len(set(tc.LIGHT.values())) == len(keys)  # all distinct
    assert len(set(tc.DARK.values())) == len(keys)


def test_dark_detection_and_tints(app):
    light, dark = QPalette(), QPalette()
    light.setColor(QPalette.Base, QColor("#ffffff"))
    dark.setColor(QPalette.Base, QColor("#1e1e1e"))
    assert not tc.is_dark(light) and tc.is_dark(dark)
    assert tc.accent("number", False).name() == tc.LIGHT["number"]
    assert tc.accent("number", True).name() == tc.DARK["number"]
    assert 0 < tc.tint("text", False).alpha() < 80  # faint, text stays readable
    assert 0 < tc.tint("text", True).alpha() < 80
    assert not tc.dot_icon("nested", True).isNull()


def test_legend_lists_all_categories(app):
    legend = tc.TypeLegend()
    texts = [lbl.text() for _, _, lbl in legend._labels]
    assert texts == [label for _, label in tc.CATEGORIES]
