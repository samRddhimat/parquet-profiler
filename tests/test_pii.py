"""PII scan: detectors, check digits, masking and confidence."""

import random

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from parquet_profiler.core.pii import (
    HIGH, LOW, MEDIUM, luhn_ok, mask, run_scan, scan_column, verhoeff_digit, verhoeff_ok, format_text,
)

R = random.Random(7)


def _posix(p) -> str:
    return str(p).replace("\\", "/")


def _aadhaar(spaced=True):
    d = str(R.randint(2, 9)) + "".join(str(R.randint(0, 9)) for _ in range(10))
    d += verhoeff_digit(d)
    return f"{d[:4]} {d[4:8]} {d[8:]}" if spaced else d


def _col(values, typ=None):
    return pa.chunked_array([pa.array(values, typ)])


def test_check_digits():
    assert verhoeff_ok("2363")  # textbook Verhoeff example: 236 + check digit 3
    assert verhoeff_digit("236") == "3"
    for _ in range(50):
        assert verhoeff_ok(_aadhaar(False))
    assert luhn_ok("4111111111111111") and not luhn_ok("4111111111111112")


@pytest.mark.parametrize("name,values,kind,level", [
    ("contact", [f"user{i}@example.com" for i in range(200)], "email", HIGH),
    ("ref", [_aadhaar() for _ in range(200)], "aadhaar", HIGH),
    ("tax", [f"ABC{R.choice('PC')}K{R.randint(1000, 9999)}Z" for _ in range(200)], "pan", HIGH),
    ("mob", [f"+91 9{R.randint(100000000, 999999999)}" for _ in range(200)], "phone_in", HIGH),
    ("x", ["4111 1111 1111 1111"] * 100 + ["5500 0000 0000 0004"] * 100, "card", HIGH),
    ("payer", [f"ravi{i}@okicici" for i in range(200)], "upi", HIGH),
    ("gst", ["33ABCPK1234Z1Z5"] * 200, "gstin", MEDIUM),
    ("masked_uid", ["XXXX XXXX 1234"] * 200, "aadhaar_masked", MEDIUM),
    ("passport_no", ["K1234567"] * 200, "passport", HIGH),
])
def test_detectors(name, values, kind, level):
    (f,) = scan_column(name, _col(values))
    assert f.kind == kind and f.level == level and f.by_values
    if kind != "aadhaar_masked":  # already masked in the data
        for ex in f.examples:  # never a full value
            assert ex not in values


def test_numbers_stored_as_integers():
    aad = [int(_aadhaar(False)) for _ in range(200)]
    assert scan_column("uid_value", _col(aad))[0].kind == "aadhaar"
    phones = [R.randint(6_000_000_000, 9_999_999_999) for _ in range(200)]
    assert scan_column("mobile", _col(phones))[0].kind == "phone_in"
    assert scan_column("order_no", _col(phones)) == []  # plain big numbers aren't phones without the name


def test_no_false_positives():
    rnd12 = [str(R.randint(10**11, 10**12 - 1)) for _ in range(1000)]  # ~10% pass Verhoeff by chance
    assert scan_column("ref_no", _col(rnd12)) == []
    assert scan_column("city", _col(["Tiruchirappalli", "Chennai"] * 100)) == []
    assert scan_column("code", _col(["K1234567"] * 200)) == []  # passport shape needs the column name


def test_name_only_and_partial():
    (f,) = scan_column("customer_name", _col(["Ravi", "Meena"] * 50))
    assert f.level == LOW and not f.by_values and f.how == "column name only"
    (f,) = scan_column("date_of_birth", None)
    assert f.kind == "dob" and f.level == LOW
    mixed = [f"a{i}@x.in" for i in range(40)] + ["n/a"] * 160  # 20% emails
    assert scan_column("misc", _col(mixed)) == []
    (f,) = scan_column("email", _col(mixed))  # ...but the name makes it worth a look
    assert f.kind == "email" and f.level == MEDIUM


def test_masking():
    assert mask("email", "ravi.kumar@gmail.com") == "ra***@gmail.com"
    assert mask("aadhaar", "2345 6789 0123") == "XXXX XXXX 0123"
    assert mask("pan", "ABCPK1234Z") == "ABC****Z"
    assert mask("phone_in", "+91 98765 43210") == "+********3210"
    assert mask("card", "4111-1111-1111-1111") == "**** **** **** 1111"


def test_scan_file_and_filter(tmp_path):
    import duckdb

    n = 3000
    path = tmp_path / "in dir" / "people.parquet"
    path.parent.mkdir()
    t = pa.table({"id": list(range(n)), "email": [f"u{i}@example.com" for i in range(n)],
                  "kyc": [_aadhaar() for _ in range(n)], "city": ["Tiruchirappalli"] * n,
                  "full_name": ["Ravi"] * n, "amount": [1.5] * n,
                  "dob": pa.array([None] * n, pa.date32())})
    pq.write_table(t, path, row_group_size=200)
    rep = run_scan(_posix(path), rows=1000)
    by = {f.column: f for f in rep.findings}
    assert set(by) == {"email", "kyc", "full_name", "dob"}
    assert by["kyc"].level == HIGH and by["email"].level == HIGH and by["dob"].level == LOW
    assert 900 <= rep.rows_sampled <= 1100
    assert {f.column for f in rep.flagged} == {"email", "kyc"}
    sql = by["kyc"].filter_sql()
    got = duckdb.connect().execute(f"SELECT count(*) FROM read_parquet('{_posix(path)}') WHERE {sql}").fetchone()[0]
    assert got == n
    text = format_text(rep)
    assert "Aadhaar" in text and "XXXX XXXX" in text
    for value in t.column("kyc").to_pylist()[:50]:
        assert value not in text


def test_cli_pii(tmp_path, capsys):
    from parquet_profiler.app import main

    p = tmp_path / "x.parquet"
    pq.write_table(pa.table({"mail": [f"a{i}@b.co" for i in range(100)]}), p)
    assert main([str(p), "--pii"]) == 1
    assert "Email address" in capsys.readouterr().out
    q = tmp_path / "clean.parquet"
    pq.write_table(pa.table({"v": list(range(100))}), q)
    assert main([_posix(q), "--pii", "--only-problems"]) == 0


# ------------------------------------------------------------------ Southeast Asia
def _nric(prefix="S"):
    from parquet_profiler.core.pii import nric_letter

    d = "".join(str(R.randint(0, 9)) for _ in range(7))
    return prefix + d + nric_letter(prefix, d)


def _mykad(dashes=True):
    d = f"{R.randint(50, 99):02d}{R.randint(1, 12):02d}{R.randint(1, 28):02d}"
    place = f"{R.choice([1, 5, 10, 14, 21, 60]):02d}"
    tail = f"{R.randint(0, 9999):04d}"
    return f"{d}-{place}-{tail}" if dashes else d + place + tail


def _thai(dashes=True):
    from parquet_profiler.core.pii import thai_check_digit

    d = str(R.randint(1, 8)) + "".join(str(R.randint(0, 9)) for _ in range(11))
    d += thai_check_digit(d)
    return f"{d[0]}-{d[1:5]}-{d[5:10]}-{d[10:12]}-{d[12]}" if dashes else d


def test_southeast_asia_check_digits():
    from parquet_profiler.core.pii import mykad_ok, nric_ok, thai_id_ok

    assert nric_ok("S1234567D") and not nric_ok("S1234567A")  # the usual worked example
    assert nric_ok("s1234567d")
    for p in "STFGM":
        assert nric_ok(_nric(p))
    assert mykad_ok("900101-14-5678") and mykad_ok("000229-10-1234")  # 29 Feb 2000
    assert not mykad_ok("901301-14-5678")  # month 13
    assert not mykad_ok("900101-00-5678") and not mykad_ok("900101-17-5678")  # no such place code
    assert not mykad_ok("010229-10-1234")  # 29 Feb 2001 / 1901
    t = _thai(False)
    assert thai_id_ok(t) and not thai_id_ok(t[:12] + str((int(t[12]) + 1) % 10))
    assert not thai_id_ok("0" + t[1:])


@pytest.mark.parametrize("name,values,kind", [
    ("customer_ref", [_nric(R.choice("STFG")) for _ in range(200)], "sg_nric"),
    ("doc", [_mykad() for _ in range(200)], "my_mykad"),
    ("ic_no", [int(_mykad(False)) for _ in range(200)], "my_mykad"),
    ("doc", [_thai() for _ in range(200)], "th_id"),
    ("doc", [int(_thai(False)) for _ in range(200)], "th_id"),
    ("psn", [f"{R.randint(1000, 9999)}-{R.randint(1000, 9999)}-{R.randint(1000, 9999)}-{R.randint(1000, 9999)}"
             for _ in range(200)], "ph_psn"),
    ("sss_no", [f"{R.randint(10, 99)}-{R.randint(1000000, 9999999)}-{R.randint(0, 9)}" for _ in range(200)],
     "ph_sss"),
    ("tin", [f"{R.randint(100, 999)}-{R.randint(100, 999)}-{R.randint(100, 999)}-000" for _ in range(200)], "ph_tin"),
    ("umid", [f"0111-{R.randint(1000000, 9999999)}-{R.randint(0, 9)}" for _ in range(200)], "ph_umid"),
    ("philhealth", [f"{R.randint(10, 99)}-{R.randint(10**8, 10**9 - 1)}-{R.randint(0, 9)}" for _ in range(200)],
     "ph_philhealth"),
])
def test_southeast_asia_ids(name, values, kind):
    (f,) = scan_column(name, _col(values))
    assert f.kind == kind and f.level == HIGH and f.by_values
    for ex in f.examples:
        assert ex not in {str(v) for v in values} and ex[-4:] in {str(v)[-4:] for v in values}


def test_southeast_asia_no_false_positives():
    # Philippine numbers have no check digit: digit runs need a matching column name
    runs = [f"{R.randint(10, 99)}-{R.randint(1000000, 9999999)}-{R.randint(0, 9)}" for _ in range(200)]
    assert scan_column("ref", _col(runs)) == []
    # NRIC-shaped codes with wrong check letters, random 13-digit numbers
    bad = [s[:8] + ("A" if s[8] != "A" else "B") for s in (_nric() for _ in range(200))]
    assert scan_column("code", _col(bad)) == []
    rnd13 = [str(R.randint(10**12, 9 * 10**12)) for _ in range(500)]  # ~10% pass the Thai check by chance
    assert scan_column("code", _col(rnd13)) == []
    (f,) = scan_column("national_id", _col(["n/a"] * 50))
    assert f.kind == "national_id" and f.level == LOW


def test_southeast_asia_filter(tmp_path):
    import duckdb

    from parquet_profiler.core.pii import Finding

    p = tmp_path / "ids.parquet"
    vals = [_nric() for _ in range(10)] + ["S000000X"] + [_mykad() for _ in range(5)] + [_thai() for _ in range(5)]
    pq.write_table(pa.table({"v": vals}), p)
    con = duckdb.connect()
    for kind, n in (("sg_nric", 10), ("my_mykad", 5), ("th_id", 5)):
        sql = Finding("v", kind, "", HIGH, 1, 1, False, True).filter_sql()
        assert con.execute(f"SELECT count(*) FROM read_parquet('{_posix(p)}') WHERE {sql}").fetchone()[0] == n
