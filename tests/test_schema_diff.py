import pyarrow as pa
import pyarrow.parquet as pq

from parquet_profiler.core.schema_diff import (
    MOVED, NULLABILITY, ONLY_A, ONLY_B, SAME, TYPE_CHANGED, compare_schemas, format_text, is_widening, load_schema,
    summarize,
)

A = pa.schema([
    pa.field("id", pa.int32(), nullable=False),
    pa.field("name", pa.string()),
    pa.field("address", pa.struct([pa.field("city", pa.string()), pa.field("zip", pa.int32())])),
    pa.field("dropped", pa.float64()),
])
B = pa.schema([
    pa.field("name", pa.string(), nullable=False),
    pa.field("id", pa.int64(), nullable=False),
    pa.field("address", pa.struct([pa.field("city", pa.string()), pa.field("zip", pa.string())])),
    pa.field("added", pa.date32()),
])


def test_compare_finds_every_kind_of_change():
    rows = {r.path: r for r in compare_schemas(A, B)}
    assert rows["id"].status == TYPE_CHANGED and "safe" in rows["id"].note
    assert rows["name"].status == NULLABILITY
    assert rows["address"].status == SAME and rows["address"].type_a == "struct<…>"
    assert rows["address.city"].status == SAME
    assert rows["address.zip"].status == TYPE_CHANGED and "incompatible" in rows["address.zip"].note
    assert rows["dropped"].status == ONLY_A
    assert rows["added"].status == ONLY_B
    assert list(rows)[-1] == "added"  # fields only in B come last
    assert summarize(list(rows.values())) == "2 type changed, 1 only in A, 1 only in B, 1 nullability changed, 2 same"


def test_order_and_identical():
    a = pa.schema([("x", pa.int64()), ("y", pa.string())])
    b = pa.schema([("y", pa.string()), ("x", pa.int64())])
    assert all(r.status == SAME for r in compare_schemas(a, b))
    assert {r.status for r in compare_schemas(a, b, ignore_order=False)} == {MOVED}
    assert summarize(compare_schemas(a, a)).startswith("Identical")


def test_widening_rules():
    assert is_widening(pa.int8(), pa.int64()) and not is_widening(pa.int64(), pa.int32())
    assert is_widening(pa.uint16(), pa.int32()) and not is_widening(pa.uint32(), pa.int32())
    assert is_widening(pa.float32(), pa.float64())
    assert not is_widening(pa.int32(), pa.string())


def test_load_and_text(tmp_path, sample_path):
    p = tmp_path / "b.parquet"
    pq.write_table(pa.table({"id": pa.array([1], pa.int32()), "extra": ["x"]}), p)
    rows = compare_schemas(load_schema(sample_path), load_schema(str(p)))
    text = format_text(rows, "sample.parquet", "b.parquet", only_diffs=True)
    assert "extra" in text and "only in B" in text and "A: sample.parquet" in text
    assert "  same" not in text
