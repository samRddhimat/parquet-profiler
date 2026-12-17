"""Data diff: added / removed / changed rows on a key, across files, folders and table versions."""

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from parquet_profiler.core.data_diff import DiffError, format_text, guess_keys, run_diff


def _posix(p) -> str:
    return str(p).replace("\\", "/")


@pytest.fixture
def pair(tmp_path):
    d = tmp_path / "in dir"  # a space in the path, on purpose
    d.mkdir()
    a = pa.table({"id": [1, 2, 3, 4, None], "city": ["Chennai", "Madurai", "Salem", "Erode", "x"],
                  "amount": [10.0, 20.0, 30.0, 40.0, 1.0], "updated": [1, 1, 1, 1, 1], "old_col": [0] * 5})
    b = pa.table({"id": pa.array([2, 3, 4, 5, None], pa.int32()),
                  "city": ["Madurai", "Tiruchirappalli", "Erode", "Vellore", "x"],
                  "amount": [20.0000001, 30.0, 41.0, 50.0, 1.0], "updated": [2, 2, 2, 2, 2], "new_col": [1] * 5})
    pq.write_table(a, d / "a.parquet")
    pq.write_table(b, d / "b.parquet")
    return d / "a.parquet", d / "b.parquet"


def test_added_removed_changed(pair):
    a, b = pair
    d = run_diff(_posix(a), str(b), ["id"], ignore=["updated"], tolerance=1e-3)  # native path for B
    try:
        assert (d.added, d.removed, d.changed, d.unchanged) == (1, 1, 2, 2)
        assert d.only_a == ["old_col"] and d.only_b == ["new_col"] and d.ignored == ["updated"]
        assert d.column_changes == {"city": 1, "amount": 1}
        assert d.added_rows == [{"id": 5, "city": "Vellore", "amount": 50.0}]
        assert d.removed_rows == [{"id": 1, "city": "Chennai", "amount": 10.0}]
        changed = {r.key["id"]: r.changes for r in d.changed_rows}
        assert changed == {3: {"city": ("Salem", "Tiruchirappalli")}, 4: {"amount": (40.0, 41.0)}}
        text = format_text(d)
        assert "1 added, 1 removed, 2 changed, 2 unchanged" in text and "city: Salem -> Tiruchirappalli" in text
    finally:
        d.close()


def test_exact_compare_and_null_key_matches(pair):
    a, b = pair
    d = run_diff(_posix(a), _posix(b), ["id"])
    try:
        assert d.changed == 4  # updated differs everywhere, amount 20 vs 20.0000001 too; null key matched
        assert d.column_changes["updated"] == 4 and d.column_changes["amount"] == 2
        assert d.unchanged == 0 and d.added == 1 and d.removed == 1
    finally:
        d.close()


def test_export_all_differences(pair, tmp_path):
    a, b = pair
    d = run_diff(_posix(a), _posix(b), ["id"], ignore=["updated"], limit=0)
    try:
        assert d.added_rows == [] and d.changed_rows == []  # no samples, counts still right
        out = d.export(str(tmp_path / "out dir" / ".." / "diff.parquet"))
        csv = d.export(_posix(tmp_path / "diff.csv"))
    finally:
        d.close()
    t = pq.read_table(out)
    assert sorted(t.column("change").to_pylist()) == ["added", "changed", "changed", "changed", "removed"]
    assert {"id", "city__a", "city__b", "amount__a", "amount__b"} <= set(t.column_names)
    assert duckdb.connect().execute(f"SELECT count(*) FROM read_csv('{csv}')").fetchone()[0] == 5


def test_same_data(tmp_path):
    p = tmp_path / "x.parquet"
    pq.write_table(pa.table({"k": [1, 2], "v": ["a", "b"]}), p)
    d = run_diff(_posix(p), _posix(p), ["k"])
    try:
        assert d.same and "No differences" in d.summary()
    finally:
        d.close()


def test_composite_key_and_errors(tmp_path):
    a, b = tmp_path / "a.parquet", tmp_path / "b.parquet"
    pq.write_table(pa.table({"o": [1, 1, 2], "line": [1, 2, 1], "qty": [5, 6, 7]}), a)
    pq.write_table(pa.table({"o": [1, 1, 2], "line": [1, 2, 1], "qty": [5, 9, 7]}), b)
    d = run_diff(_posix(a), _posix(b), ["o", "line"])
    try:
        assert d.changed == 1 and d.changed_rows[0].key == {"o": 1, "line": 2}
    finally:
        d.close()
    with pytest.raises(DiffError, match=r"not unique in A \(a.parquet\)"):
        run_diff(_posix(a), _posix(b), ["o"])
    with pytest.raises(DiffError, match="not in A"):
        run_diff(_posix(a), _posix(b), ["nope"])
    with pytest.raises(DiffError, match="at least one key"):
        run_diff(_posix(a), _posix(b), [])


def test_type_change_compares_as_text(tmp_path):
    a, b = tmp_path / "a.parquet", tmp_path / "b.parquet"
    pq.write_table(pa.table({"id": [1, 2], "code": [7, 8]}), a)
    pq.write_table(pa.table({"id": [1, 2], "code": ["7", "x"]}), b)
    d = run_diff(_posix(a), _posix(b), ["id"])
    try:
        assert d.changed == 1 and d.changed_rows[0].changes == {"code": (8, "x")}
    finally:
        d.close()


def test_folders(tmp_path):
    for side, vals in (("a", [1, 2, 3, 4]), ("b", [1, 2, 3, 40])):
        for part, ids in (("p=1", [1, 2]), ("p=2", [3, 4])):
            (tmp_path / side / part).mkdir(parents=True)
            pq.write_table(pa.table({"id": ids, "v": [vals[i - 1] for i in ids]}), tmp_path / side / part / "f.parquet")
    d = run_diff(_posix(tmp_path / "a"), _posix(tmp_path / "b"), ["id"])
    try:
        assert d.changed == 1 and d.changed_rows[0].changes == {"v": (4, 40)}
        assert "p" in d.compared  # partition column is compared too
    finally:
        d.close()


def test_delta_versions(tmp_path):
    deltalake = pytest.importorskip("deltalake")
    path = _posix(tmp_path / "orders")
    deltalake.write_deltalake(path, pa.table({"id": [1, 2, 3], "status": ["new", "new", "new"]}))  # v0
    dt = deltalake.DeltaTable(path)
    dt.update(updates={"status": "'paid'"}, predicate="id = 2")  # v1
    dt.delete("id = 3")  # v2
    deltalake.write_deltalake(path, pa.table({"id": [4], "status": ["new"]}), mode="append")  # v3
    d = run_diff(path, path, ["id"], as_of_a=0)
    try:
        assert (d.added, d.removed, d.changed) == (1, 1, 1)
        assert d.changed_rows[0].changes == {"status": ("new", "paid")}
        assert d.a.label.endswith("(version 0)") or "0" in d.a.label
    finally:
        d.close()


def test_minio_both_sides(minio_bucket, tmp_path):
    opts, bucket = minio_bucket
    d = run_diff(f"s3://{bucket}/sales/year=2023/part-0.parquet", f"s3://{bucket}/single.parquet", ["id"], opts)
    try:
        assert d.same
    finally:
        d.close()


def test_guess_keys():
    assert guess_keys(["a", "ID", "b"], ["ID", "a"]) == ["ID"]
    assert guess_keys(["order_id", "x"], ["order_id"]) == ["order_id"]
    assert guess_keys(["is_valid", "x"], ["is_valid", "x"]) == []


def test_cli_diff(pair, capsys, tmp_path):
    from parquet_profiler.app import main

    a, b = pair
    assert main(["--diff", str(a), _posix(b), "--key", "id", "--ignore", "updated", "--tolerance", "0.001",
                 "--export", str(tmp_path / "d.parquet")]) == 1
    out = capsys.readouterr().out
    assert "1 added, 1 removed, 2 changed" in out and "Saved every difference" in out
    assert main(["--diff", str(a), str(a), "--key", "id"]) == 0
    assert main(["--diff", str(a), str(b), "--key", "nope"]) == 2
