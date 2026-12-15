"""Table definition / structure panel: logical schema tree, file info, row groups, raw Parquet schema."""

from __future__ import annotations

import pyarrow as pa
from PySide6.QtCore import Qt
from PySide6.QtWidgets import (
    QHeaderView,
    QPlainTextEdit,
    QTableWidget,
    QTableWidgetItem,
    QTabWidget,
    QTreeWidget,
    QTreeWidgetItem,
    QTreeWidgetItemIterator,
    QVBoxLayout,
    QWidget,
)

from ..core.reader import ParquetReader
from ..core.stats import file_summary, human_bytes, row_group_summary
from . import type_colors


def _type_label(t: pa.DataType) -> str:
    if pa.types.is_struct(t):
        return "struct"
    if pa.types.is_list(t) or pa.types.is_large_list(t):
        return "list"
    if pa.types.is_map(t):
        return "map"
    return str(t)


def _add_field(parent, field: pa.Field) -> QTreeWidgetItem:
    item = QTreeWidgetItem(parent, [field.name, _type_label(field.type), "yes" if field.nullable else "no"])
    cat = type_colors.type_category(field.type)
    item.setData(0, Qt.UserRole, cat)
    item.setIcon(0, type_colors.dot_icon(cat))
    item.setToolTip(0, type_colors.LABELS[cat])
    item.setToolTip(1, f"{field.type}  ({type_colors.LABELS[cat]})")
    t = field.type
    if pa.types.is_struct(t):
        for i in range(t.num_fields):
            _add_field(item, t.field(i))
    elif pa.types.is_list(t) or pa.types.is_large_list(t) or pa.types.is_fixed_size_list(t):
        _add_field(item, t.value_field)
    elif pa.types.is_map(t):
        _add_field(item, t.key_field)
        _add_field(item, t.item_field)
    return item


class SchemaPanel(QWidget):
    def __init__(self, parent=None):
        super().__init__(parent)
        self.tabs = QTabWidget()

        self.tree = QTreeWidget()
        self.tree.setHeaderLabels(["Column", "Type", "Nullable"])
        self.tree.setAlternatingRowColors(True)
        self.tree.header().setSectionResizeMode(0, QHeaderView.ResizeToContents)

        self.info = QTableWidget(0, 2)
        self.info.setHorizontalHeaderLabels(["Property", "Value"])
        self.info.verticalHeader().hide()
        self.info.horizontalHeader().setStretchLastSection(True)
        self.info.setEditTriggers(QTableWidget.NoEditTriggers)

        self.row_groups = QTableWidget(0, 4)
        self.row_groups.setHorizontalHeaderLabels(["Row group", "Rows", "Compressed", "Uncompressed"])
        self.row_groups.verticalHeader().hide()
        self.row_groups.horizontalHeader().setStretchLastSection(True)
        self.row_groups.setEditTriggers(QTableWidget.NoEditTriggers)

        self.raw = QPlainTextEdit()
        self.raw.setReadOnly(True)
        self.raw.setLineWrapMode(QPlainTextEdit.NoWrap)

        self.tabs.addTab(self.tree, "Structure")
        self.tabs.addTab(self.info, "File")
        self.tabs.addTab(self.row_groups, "Row groups")
        self.tabs.addTab(self.raw, "Parquet schema")

        lay = QVBoxLayout(self)
        lay.setContentsMargins(0, 0, 0, 0)
        lay.addWidget(self.tabs)

    def refresh_colors(self) -> None:
        """Re-color the type dots (after a light/dark theme change)."""
        dark = type_colors.is_dark(self.palette())
        it = QTreeWidgetItemIterator(self.tree)
        while it.value():
            item = it.value()
            cat = item.data(0, Qt.UserRole)
            if cat:
                item.setIcon(0, type_colors.dot_icon(cat, dark))
            it += 1

    def clear(self) -> None:
        self.tree.clear()
        self.info.setRowCount(0)
        self.row_groups.setRowCount(0)
        self.raw.clear()

    def set_reader(self, reader: ParquetReader) -> None:
        self.clear()
        for field in reader.schema:
            _add_field(self.tree, field)
        self.tree.expandToDepth(0)

        summary = {"Source": reader.source.url, **file_summary(reader.metadata, reader.source.size())}
        self.info.setRowCount(len(summary))
        for r, (k, v) in enumerate(summary.items()):
            self.info.setItem(r, 0, QTableWidgetItem(k))
            self.info.setItem(r, 1, QTableWidgetItem(f"{v:,}" if isinstance(v, int) else str(v)))
        self.info.resizeColumnToContents(0)

        rgs = row_group_summary(reader.metadata)
        # thousands of row groups is fine; cap only absurd cases to stay snappy
        rgs = rgs[:100_000]
        self.row_groups.setRowCount(len(rgs))
        for r, rg in enumerate(rgs):
            vals = [str(rg["Row group"]), f"{rg['Rows']:,}", human_bytes(rg["Compressed"]), human_bytes(rg["Uncompressed"])]
            for c, v in enumerate(vals):
                self.row_groups.setItem(r, c, QTableWidgetItem(v))

        self.raw.setPlainText(str(reader.parquet_file.schema))
