"""Data type categories and their colors (no Qt needed).

Every Arrow type falls into one *category* (number, text, date/time, ...). The
GUI (``ui/type_colors.py``) and the HTML profile report both use these, so a
column has the same color everywhere.
"""

from __future__ import annotations

import pyarrow as pa

# (key, label shown in the legend), in palette order
CATEGORIES: list[tuple[str, str]] = [
    ("number", "Number"),
    ("text", "Text"),
    ("datetime", "Date/time"),
    ("boolean", "Boolean"),
    ("nested", "Nested"),
    ("binary", "Binary"),
    ("other", "Other"),
]
LABELS = dict(CATEGORIES)

# accent colors per theme (light background / dark background)
LIGHT = {
    "number": "#257de0",
    "text": "#f47230",
    "datetime": "#00b894",
    "boolean": "#f2a600",
    "nested": "#ee7fac",
    "binary": "#008a17",
    "other": "#6a4ce2",
}
DARK = {
    "number": "#338ced",
    "text": "#e76624",
    "datetime": "#00a888",
    "boolean": "#d28e05",
    "nested": "#e24d8b",
    "binary": "#0aac23",
    "other": "#9887ef",
}
# opacity of the cell tint drawn over the normal row background
TINT_ALPHA = {False: 26, True: 46}  # light, dark (0-255)


def type_category(t: pa.DataType) -> str:
    """Map an Arrow type to one of the CATEGORIES keys."""
    if pa.types.is_dictionary(t):
        t = t.value_type
    if pa.types.is_boolean(t):
        return "boolean"
    if pa.types.is_integer(t) or pa.types.is_floating(t) or pa.types.is_decimal(t):
        return "number"
    if pa.types.is_string(t) or pa.types.is_large_string(t) or getattr(pa.types, "is_string_view", lambda _: False)(t):
        return "text"
    if (
        pa.types.is_timestamp(t) or pa.types.is_date(t) or pa.types.is_time(t)
        or pa.types.is_duration(t) or pa.types.is_interval(t)
    ):
        return "datetime"
    if pa.types.is_binary(t) or pa.types.is_large_binary(t) or pa.types.is_fixed_size_binary(t):
        return "binary"
    if pa.types.is_nested(t):  # struct, list, large_list, fixed_size_list, map, union
        return "nested"
    return "other"
