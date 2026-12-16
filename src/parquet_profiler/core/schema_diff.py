"""Compare the schemas of two Parquet files or datasets (footers only, no data read)."""

from __future__ import annotations

from dataclasses import dataclass

import pyarrow as pa

SAME = "same"
TYPE_CHANGED = "type changed"
NULLABILITY = "nullability changed"
ONLY_A = "only in A"
ONLY_B = "only in B"
MOVED = "moved"

# int8 -> int64, float32 -> float64 and the like: readers can widen these safely
_WIDENING = [
    (pa.types.is_signed_integer, lambda a, b: pa.types.is_signed_integer(b) and b.bit_width >= a.bit_width),
    (pa.types.is_unsigned_integer, lambda a, b: (pa.types.is_unsigned_integer(b) and b.bit_width >= a.bit_width)
     or (pa.types.is_signed_integer(b) and b.bit_width > a.bit_width)),
    (pa.types.is_floating, lambda a, b: pa.types.is_floating(b) and b.bit_width >= a.bit_width),
    (pa.types.is_string, lambda a, b: pa.types.is_large_string(b) or pa.types.is_string(b)),
]


def is_widening(a: pa.DataType, b: pa.DataType) -> bool:
    for test, ok in _WIDENING:
        if test(a):
            return ok(a, b)
    return False


@dataclass
class FieldDiff:
    path: str  # e.g. "address.city"
    status: str
    type_a: str = ""
    type_b: str = ""
    nullable_a: bool | None = None
    nullable_b: bool | None = None
    position_a: int | None = None
    position_b: int | None = None
    note: str = ""

    @property
    def differs(self) -> bool:
        return self.status != SAME


def _flatten(schema: pa.Schema) -> list[tuple[str, pa.Field, int]]:
    """Every field, nested struct members included, as ``(dotted path, field, top-level position)``."""
    out = []

    def walk(prefix: str, f: pa.Field, pos: int):
        path = f"{prefix}{f.name}"
        out.append((path, f, pos))
        t = f.type
        if pa.types.is_struct(t):
            for i in range(t.num_fields):
                walk(path + ".", t.field(i), pos)

    for i, f in enumerate(schema):
        walk("", f, i)
    return out


def _short_type(t: pa.DataType) -> str:
    # a struct's members get rows of their own, so keep its own row short
    return "struct<…>" if pa.types.is_struct(t) else str(t)


def compare_schemas(a: pa.Schema, b: pa.Schema, ignore_order: bool = True) -> list[FieldDiff]:
    """One row per field in either schema, A's order first, then fields only in B."""
    fa, fb = _flatten(a), _flatten(b)
    ib = {p: (f, pos) for p, f, pos in fb}
    ia = {p for p, _, _ in fa}
    rows: list[FieldDiff] = []
    for path, f, pos in fa:
        if path not in ib:
            rows.append(FieldDiff(path, ONLY_A, _short_type(f.type), "", f.nullable, None, pos, None))
            continue
        g, pos_b = ib[path]
        d = FieldDiff(path, SAME, _short_type(f.type), _short_type(g.type), f.nullable, g.nullable, pos, pos_b)
        struct_both = pa.types.is_struct(f.type) and pa.types.is_struct(g.type)
        if not struct_both and not f.type.equals(g.type):
            d.status = TYPE_CHANGED
            if is_widening(f.type, g.type):
                d.note = "B widens A (safe to read together)"
            elif is_widening(g.type, f.type):
                d.note = "A widens B (safe to read together)"
            else:
                d.note = "incompatible: a cast is needed"
        elif f.nullable != g.nullable:
            d.status = NULLABILITY
            d.note = "B allows nulls" if g.nullable else "B is NOT NULL"
        elif not ignore_order and "." not in path and pos != pos_b:
            d.status = MOVED
            d.note = f"column {pos + 1} in A, {pos_b + 1} in B"
        rows.append(d)
    for path, g, pos in fb:
        if path not in ia:
            rows.append(FieldDiff(path, ONLY_B, "", _short_type(g.type), None, g.nullable, None, pos))
    return rows


def summarize(rows: list[FieldDiff]) -> str:
    if not rows:
        return "Both schemas are empty."
    counts: dict[str, int] = {}
    for r in rows:
        counts[r.status] = counts.get(r.status, 0) + 1
    if set(counts) == {SAME}:
        return f"Identical: {counts[SAME]} fields match."
    order = [TYPE_CHANGED, ONLY_A, ONLY_B, NULLABILITY, MOVED, SAME]
    return ", ".join(f"{counts[s]} {s}" for s in order if s in counts)


def format_text(rows: list[FieldDiff], name_a: str = "A", name_b: str = "B", only_diffs: bool = False) -> str:
    """Plain-text table, for the command line."""
    shown = [r for r in rows if r.differs] if only_diffs else rows
    head = ("Field", "Status", f"Type in {name_a}"[:40], f"Type in {name_b}"[:40], "Note")
    data = [(r.path, r.status, r.type_a or "-", r.type_b or "-", r.note) for r in shown]
    widths = [min(48, max(len(h), *(len(d[i]) for d in data))) if data else len(h) for i, h in enumerate(head)]
    line = lambda cells: "  ".join(str(c)[:w].ljust(w) for c, w in zip(cells, widths)).rstrip()  # noqa: E731
    out = [f"A: {name_a}", f"B: {name_b}", summarize(rows), "", line(head), line(["-" * w for w in widths])]
    out += [line(d) for d in data]
    return "\n".join(out)


def load_schema(url: str, storage_options: dict | None = None) -> pa.Schema:
    """Arrow schema of a file, folder or glob (reads footers only)."""
    from .reader import ParquetReader
    from .source import resolve

    with ParquetReader(resolve(url, storage_options), cache_blocks=1) as r:
        return r.schema
