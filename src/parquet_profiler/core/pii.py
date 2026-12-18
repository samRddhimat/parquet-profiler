"""PII scan: find columns that hold personal data (emails, phone numbers, Aadhaar, PAN, NRIC, …).

Each text or whole-number column is checked on a sample of rows spread over the
file (10,000 by default, taken from evenly spaced row groups). A value counts
only if it has the right shape *and* passes the check digit where the ID has one
(Aadhaar: Verhoeff, cards: Luhn, Singapore NRIC/FIN: check letter,
Thailand ID: check digit, Malaysia MyKad: a real birth date and place-of-birth code), so random 12-digit numbers aren't flagged as
Aadhaar. Column names (``email``, ``mobile``, ``aadhaar``, ``dob``, …) are used as
a second signal, and alone they give a low-confidence finding.

Examples are always masked (``ra***@gmail.com``, ``XXXX XXXX 1234``): the report
itself never shows a full personal value.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

import pyarrow as pa
import pyarrow.parquet as pq

from .deletes import drop_deleted

SAMPLE_ROWS = 10_000
MIN_SHARE = 0.3  # flag a column when at least this share of its sampled values match
HIGH, MEDIUM, LOW = "high", "medium", "low"
LEVEL_ORDER = {HIGH: 0, MEDIUM: 1, LOW: 2}

# --------------------------------------------------------------- check digits
_V_D = [[0, 1, 2, 3, 4, 5, 6, 7, 8, 9], [1, 2, 3, 4, 0, 6, 7, 8, 9, 5], [2, 3, 4, 0, 1, 7, 8, 9, 5, 6],
        [3, 4, 0, 1, 2, 8, 9, 5, 6, 7], [4, 0, 1, 2, 3, 9, 5, 6, 7, 8], [5, 9, 8, 7, 6, 0, 4, 3, 2, 1],
        [6, 5, 9, 8, 7, 1, 0, 4, 3, 2], [7, 6, 5, 9, 8, 2, 1, 0, 4, 3], [8, 7, 6, 5, 9, 3, 2, 1, 0, 4],
        [9, 8, 7, 6, 5, 4, 3, 2, 1, 0]]
_V_P = [[0, 1, 2, 3, 4, 5, 6, 7, 8, 9], [1, 5, 7, 6, 2, 8, 3, 0, 9, 4], [5, 8, 0, 3, 7, 9, 6, 1, 4, 2],
        [8, 9, 1, 6, 0, 4, 3, 5, 2, 7], [9, 4, 5, 3, 1, 2, 6, 8, 7, 0], [4, 2, 8, 6, 5, 7, 3, 9, 0, 1],
        [2, 7, 9, 3, 8, 0, 6, 4, 1, 5], [7, 0, 4, 6, 9, 1, 3, 2, 5, 8]]
_V_INV = [0, 4, 3, 2, 1, 5, 6, 7, 8, 9]


def verhoeff_ok(digits: str) -> bool:
    c = 0
    for i, ch in enumerate(reversed(digits)):
        c = _V_D[c][_V_P[i % 8][int(ch)]]
    return c == 0


def verhoeff_digit(digits: str) -> str:
    """The check digit to append to ``digits`` (handy for making test data)."""
    c = 0
    for i, ch in enumerate(reversed(digits)):
        c = _V_D[c][_V_P[(i + 1) % 8][int(ch)]]
    return str(_V_INV[c])


def luhn_ok(digits: str) -> bool:
    total = 0
    for i, ch in enumerate(reversed(digits)):
        d = int(ch)
        if i % 2:
            d *= 2
            if d > 9:
                d -= 9
        total += d
    return total % 10 == 0


# Singapore NRIC / FIN: weights over the 7 digits, an offset by prefix, then a check letter
_SG_W = (2, 7, 6, 5, 4, 3, 2)
_SG_LETTERS = {"S": "JZIHGFEDCBA", "T": "JZIHGFEDCBA", "F": "XWUTRQPNMLK", "G": "XWUTRQPNMLK",
               "M": "XWUTRQPNJLK"}
_SG_OFFSET = {"S": 0, "T": 4, "F": 0, "G": 4, "M": 3}


def nric_ok(v: str) -> bool:
    v = v.strip().upper()
    if len(v) != 9 or v[0] not in _SG_LETTERS or not v[1:8].isdigit():
        return False
    total = sum(int(d) * w for d, w in zip(v[1:8], _SG_W)) + _SG_OFFSET[v[0]]
    return _SG_LETTERS[v[0]][total % 11] == v[8]


def nric_letter(prefix: str, digits: str) -> str:
    """The check letter for ``prefix`` + 7 ``digits`` (handy for making test data)."""
    total = sum(int(d) * w for d, w in zip(digits, _SG_W)) + _SG_OFFSET[prefix]
    return _SG_LETTERS[prefix][total % 11]


# Malaysia MyKad: YYMMDD-PB-###G, a real birth date and a known place-of-birth code
_MY_PLACES = set(range(1, 17)) | set(range(21, 69)) | {71, 72} | set(range(74, 80)) | set(range(82, 94)) | {98, 99}


def mykad_ok(v: str) -> bool:
    import datetime

    d = _digits(v)
    if len(d) != 12 or int(d[6:8]) not in _MY_PLACES:
        return False
    yy, mm, dd = int(d[:2]), int(d[2:4]), int(d[4:6])
    for century in (1900, 2000):
        try:
            datetime.date(century + yy, mm, dd)
            return True
        except ValueError:
            continue
    return False


def thai_id_ok(v: str) -> bool:
    d = _digits(v)
    if len(d) != 13 or d[0] in "09":
        return False
    total = sum(int(d[i]) * (13 - i) for i in range(12))
    return (11 - total % 11) % 10 == int(d[12])


def thai_check_digit(first12: str) -> str:
    total = sum(int(first12[i]) * (13 - i) for i in range(12))
    return str((11 - total % 11) % 10)


# ------------------------------------------------------------------ detectors
@dataclass(frozen=True)
class Kind:
    key: str
    label: str
    pattern: str  # full-match regex (Python and RE2/DuckDB compatible)
    names: tuple[str, ...] = ()  # column-name hints (lower case, matched as words)
    check: object = None  # extra validation on the digits / value
    sensitive: bool = True  # government / financial ID: high when found in values
    numeric: bool = False  # may be stored as a whole number column


def _digits(v: str) -> str:
    return re.sub(r"\D", "", v)


KINDS: list[Kind] = [
    Kind("email", "Email address", r"[A-Za-z0-9._%+'-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}",
         ("email", "e_mail", "mail", "email_id", "emailid"), sensitive=False),
    Kind("aadhaar", "Aadhaar number", r"[2-9][0-9]{3}[ -]?[0-9]{4}[ -]?[0-9]{4}",
         ("aadhaar", "aadhar", "adhar", "uid", "uidai"), check=lambda v: verhoeff_ok(_digits(v)), numeric=True),
    Kind("aadhaar_masked", "Masked Aadhaar", r"[Xx*]{4}[ -]?[Xx*]{4}[ -]?[0-9]{4}", ("aadhaar", "aadhar"),
         sensitive=False),
    Kind("pan", "PAN (Indian tax ID)", r"[A-Za-z]{3}[PCHFATBLJGpchfatbljg][A-Za-z][0-9]{4}[A-Za-z]",
         ("pan", "pan_no", "pan_number", "pancard", "pan_card")),
    Kind("gstin", "GSTIN (contains a PAN)", r"[0-3][0-9][A-Za-z]{5}[0-9]{4}[A-Za-z][1-9A-Za-z][Zz][0-9A-Za-z]",
         ("gst", "gstin", "gst_no"), sensitive=False),
    Kind("card", "Payment card number", r"[0-9]{4}[ -]?[0-9]{4}[ -]?[0-9]{4}[ -]?[0-9]{1,7}",
         ("card", "card_no", "card_number", "cc", "credit_card", "debit_card"),
         check=lambda v: 13 <= len(_digits(v)) <= 19 and luhn_ok(_digits(v)), numeric=True),
    Kind("phone_in", "Indian mobile number", r"(\+?91[ -]?|0)?[6-9][0-9]{4}[ -]?[0-9]{5}",
         ("phone", "mobile", "mobile_no", "phone_no", "contact", "contact_no", "cell", "whatsapp", "msisdn"),
         sensitive=False, numeric=True),
    Kind("phone", "Phone number (international)", r"\+[1-9][0-9 ()-]{7,18}[0-9]",
         ("phone", "mobile", "telephone", "tel", "contact"), check=lambda v: 8 <= len(_digits(v)) <= 15,
         sensitive=False),
    Kind("upi", "UPI ID", r"[A-Za-z0-9._-]{2,256}@[A-Za-z]{2,64}", ("upi", "vpa", "upi_id"), sensitive=False),
    Kind("ifsc", "IFSC bank code", r"[A-Za-z]{4}0[A-Za-z0-9]{6}", ("ifsc",), sensitive=False),
    Kind("ipv4", "IP address", r"(25[0-5]|2[0-4][0-9]|1?[0-9]?[0-9])(\.(25[0-5]|2[0-4][0-9]|1?[0-9]?[0-9])){3}",
         ("ip", "ip_address", "ipaddr", "client_ip"), sensitive=False),
    # Southeast Asia
    Kind("sg_nric", "Singapore NRIC/FIN", r"[STFGMstfgm][0-9]{7}[A-Za-z]",
         ("nric", "fin", "nric_no", "nric_fin", "uin"), check=nric_ok),
    Kind("my_mykad", "Malaysia MyKad (NRIC)", r"[0-9]{6}-?[0-9]{2}-?[0-9]{4}",
         ("mykad", "nric", "ic", "ic_no", "ic_number", "kad_pengenalan", "no_kp"), check=mykad_ok, numeric=True),
    Kind("th_id", "Thailand national ID", r"[1-8][ -]?[0-9]{4}[ -]?[0-9]{5}[ -]?[0-9]{2}[ -]?[0-9]",
         ("thai_id", "citizen_id", "id_card", "idcard", "bat_prachachon"), check=thai_id_ok, numeric=True),
    Kind("ph_psn", "Philippines PhilSys number (PSN/PCN)", r"[0-9]{4}-?[0-9]{4}-?[0-9]{4}-?[0-9]{4}",
         ("psn", "pcn", "philsys", "philid", "phil_id", "national_id_ph"), numeric=True),
    Kind("ph_sss", "Philippines SSS number", r"[0-9]{2}-?[0-9]{7}-?[0-9]", ("sss", "sss_no", "sss_number"),
         numeric=True),
    Kind("ph_tin", "Philippines TIN", r"[0-9]{3}-?[0-9]{3}-?[0-9]{3}(-?[0-9]{3,5})?", ("tin", "tin_no", "bir_tin"),
         numeric=True),
    Kind("ph_umid", "Philippines UMID (CRN)", r"[0-9]{4}-?[0-9]{7}-?[0-9]", ("umid", "crn", "umid_crn"),
         numeric=True),
    Kind("ph_philhealth", "Philippines PhilHealth number", r"[0-9]{2}-?[0-9]{9}-?[0-9]",
         ("philhealth", "phic", "philhealth_no", "pin_philhealth"), numeric=True),
    Kind("passport", "Indian passport number", r"[A-Za-z][1-9][0-9]{5}[1-9]", ("passport", "passport_no")),
    Kind("voter_id", "Voter ID (EPIC)", r"[A-Za-z]{3}[0-9]{7}", ("voter", "voter_id", "epic", "epic_no")),
]
# shapes that are too generic to trust from values alone: need the column name too
NAME_REQUIRED = {"passport", "voter_id", "ifsc",
                 # Philippine numbers have no public check digit: plain digit runs need the column name
                 "ph_psn", "ph_sss", "ph_tin", "ph_umid", "ph_philhealth"}
# not personal on their own (a business's GSTIN, a bank branch, an already masked ID): never above medium
CAPPED = {"gstin", "ifsc", "ipv4", "aadhaar_masked"}
# personal data that can't be recognised by shape: column name only
NAME_ONLY = [
    ("name", "Person's name", ("name", "first_name", "last_name", "full_name", "firstname", "lastname",
                               "customer_name", "fullname", "surname", "middle_name", "father_name")),
    ("dob", "Date of birth", ("dob", "date_of_birth", "birth_date", "birthdate", "birthday")),
    ("address", "Postal address", ("address", "addr", "street", "address_line1", "address_line_1", "pincode",
                                   "pin_code", "zip", "zipcode", "postal_code")),
    ("account", "Bank account number", ("account_no", "account_number", "acct_no", "bank_account", "acc_no")),
    ("gender", "Gender", ("gender", "sex")),
    ("national_id", "National ID number", ("national_id", "nationalid", "national_id_no", "id_number", "nid")),
]
_BY_KEY = {k.key: k for k in KINDS}
_COMPILED = {k.key: re.compile(k.pattern) for k in KINDS}


def _words(name: str) -> set[str]:
    n = re.sub(r"([a-z])([A-Z])", r"\1_\2", name).lower()
    parts = [p for p in re.split(r"[^a-z0-9]+", n) if p]
    return set(parts) | {"_".join(parts)}


def _name_hits(column: str, names) -> bool:
    w = _words(column)
    return any(n in w for n in names)


# ------------------------------------------------------------------ masking
def mask(kind: str, v: str) -> str:
    v = str(v)
    if kind == "email":
        user, _, dom = v.partition("@")
        return (user[:2] + "***@" + dom) if dom else "***"
    if kind == "upi":
        user, _, dom = v.partition("@")
        return user[:2] + "***@" + dom
    if kind in ("aadhaar", "aadhaar_masked"):
        return "XXXX XXXX " + _digits(v)[-4:]
    if kind in ("card",):
        return "**** **** **** " + _digits(v)[-4:]
    if kind in ("phone_in", "phone"):
        d = _digits(v)
        return ("+" if v.startswith("+") else "") + "*" * max(0, len(d) - 4) + d[-4:]
    if kind == "pan":
        return v[:3] + "****" + v[-1]
    if kind == "gstin":
        return v[:2] + "***********" + v[-2:]
    if kind.startswith(("sg_", "my_", "th_", "ph_")):
        return _keep_last(v, 4)
    if kind == "ipv4":
        return v.split(".")[0] + ".*.*.*"
    if len(v) <= 4:
        return "*" * len(v)
    return v[:1] + "*" * (len(v) - 3) + v[-2:]


def _keep_last(v: str, n: int) -> str:
    """Hide every letter and digit but the last ``n``; keep dashes and spaces so the shape shows."""
    idx = [i for i, ch in enumerate(v) if ch.isalnum()]
    hide = set(idx[:-n]) if len(idx) > n else set(idx)
    return "".join("*" if i in hide else ch for i, ch in enumerate(v))


# ------------------------------------------------------------------ results
@dataclass
class Finding:
    column: str
    kind: str
    label: str
    level: str  # HIGH, MEDIUM, LOW
    matches: int  # sampled values that match
    checked: int  # sampled non-empty values
    by_name: bool  # the column name suggests it too
    by_values: bool
    examples: list[str] = field(default_factory=list)  # masked

    @property
    def share(self) -> float:
        return self.matches / self.checked if self.checked else 0.0

    @property
    def how(self) -> str:
        if self.by_values and self.by_name:
            return "values and column name"
        return "values" if self.by_values else "column name only"

    def filter_sql(self) -> str | None:
        """A filter (SQL WHERE) showing the rows whose value has this shape, or None."""
        k = _BY_KEY.get(self.kind)
        if k is None or not self.by_values:
            return None
        pat = "^(" + k.pattern + ")$"
        col = '"' + self.column.replace('"', '""') + '"'
        return f"regexp_matches(trim(CAST({col} AS VARCHAR)), '{pat.replace(chr(39), chr(39) * 2)}')"


@dataclass
class PiiReport:
    source: str
    rows_sampled: int
    columns_checked: int
    findings: list[Finding]

    @property
    def flagged(self) -> list[Finding]:
        return [f for f in self.findings if f.level in (HIGH, MEDIUM)]

    def summary(self) -> str:
        if not self.findings:
            return (f"No personal data found in {self.columns_checked} column(s) "
                    f"({self.rows_sampled:,} sampled rows).")
        cols = sorted({f.column for f in self.findings})
        hi = len({f.column for f in self.findings if f.level == HIGH})
        return (f"{len(cols)} column(s) may hold personal data ({hi} with high confidence), "
                f"from {self.rows_sampled:,} sampled rows.")


# ------------------------------------------------------------------ scanning
def sample_rows(reader, rows: int = SAMPLE_ROWS, columns: list[str] | None = None) -> pa.Table | None:
    """About ``rows`` rows from row groups spread evenly over the whole file or dataset."""
    rg_map = reader.rg_map
    if not rg_map or not reader.num_rows:
        return None
    cols = [c for c in (columns or reader.file_schema.names) if c in reader.file_schema.names]
    if not cols:
        return None
    avg = max(1, reader.num_rows // len(rg_map))
    picks = max(1, min(len(rg_map), 8, -(-rows // avg)))
    if picks >= len(rg_map):
        chosen = list(range(len(rg_map)))
    else:
        step = (len(rg_map) - 1) / max(1, picks - 1) if picks > 1 else 0
        chosen = sorted({round(i * step) for i in range(picks)})
    per = -(-rows // len(chosen))
    out = []
    for g in chosen:
        pi, li = rg_map[g]
        part = reader.parts[pi]
        have = [c for c in cols if c in part.columns]
        if not have:
            continue
        with reader.source.open_file(part.path) as fh:
            pf = pq.ParquetFile(fh, metadata=part.metadata)
            for batch in pf.iter_batches(batch_size=min(per, 65_536), row_groups=[li], columns=have,
                                         use_threads=False):
                batch = drop_deleted(batch, part.deleted, reader.rg_file_start[g])
                out.append(pa.Table.from_batches([batch]).slice(0, per))
                break
    if not out:
        return None
    try:
        return pa.concat_tables(out, promote_options="permissive")
    except (pa.ArrowInvalid, pa.ArrowTypeError):
        return out[0]


def _as_text(col: pa.ChunkedArray) -> list[str] | None:
    t = col.type
    if pa.types.is_dictionary(t):
        col = col.cast(t.value_type)
        t = col.type
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        vals = col.drop_null().to_pylist()
    elif pa.types.is_integer(t):
        vals = [str(v) for v in col.drop_null().to_pylist()]
    else:
        return None
    return [v.strip() for v in vals if v is not None and v.strip()]


def scan_column(name: str, col: pa.ChunkedArray | None, min_share: float = MIN_SHARE) -> list[Finding]:
    """Findings for one column (``col`` may be None to check the name only)."""
    vals = _as_text(col) if col is not None else None
    is_int = col is not None and pa.types.is_integer(col.type)
    findings: list[Finding] = []
    taken_by_values = False
    if vals:
        distinct = list(dict.fromkeys(vals))  # unique values, first-seen order, for examples
        best: list[Finding] = []
        for k in KINDS:
            if is_int and not (k.numeric and (k.check is not None or _name_hits(name, k.names))):
                continue  # plain numbers: only check-digit IDs, or phone numbers in a "phone" column
            rx = _COMPILED[k.key]
            hits = [v for v in vals if rx.fullmatch(v) and (k.check is None or k.check(v))]
            if not hits:
                continue
            share = len(hits) / len(vals)
            by_name = _name_hits(name, k.names)
            if k.key in NAME_REQUIRED and not by_name:
                continue
            if share < min_share and not (by_name and share >= 0.05):
                continue
            if k.sensitive:
                level = HIGH if share >= 0.5 or by_name else MEDIUM
            elif k.key in CAPPED:
                level = MEDIUM
            else:
                level = HIGH if share >= 0.8 or (share >= 0.5 and by_name) else MEDIUM
            hit_set = set(hits)
            ex = list(dict.fromkeys(mask(k.key, v) for v in distinct if v in hit_set))[:3]
            best.append(Finding(name, k.key, k.label, level, len(hits), len(vals), by_name, True, ex))
        if best:
            # one shape per column: the one matching most values (then the stricter, earlier one)
            best.sort(key=lambda f: (-f.matches, LEVEL_ORDER[f.level]))
            findings.append(best[0])
            taken_by_values = True
    if not taken_by_values:
        for k in KINDS:
            if _name_hits(name, k.names) and not (k.key == "aadhaar_masked"):
                findings.append(Finding(name, k.key, k.label, LOW, 0, len(vals or []), True, False))
                break
        else:
            for key, label, names in NAME_ONLY:
                if _name_hits(name, names):
                    findings.append(Finding(name, key, label, LOW, 0, len(vals or []), True, False))
                    break
    return findings


def scan(reader, rows: int = SAMPLE_ROWS, min_share: float = MIN_SHARE) -> PiiReport:
    """Scan every top-level column of an open file, folder or table."""
    names = list(reader.file_schema.names)
    sample = sample_rows(reader, rows, names)
    findings: list[Finding] = []
    checked = 0
    for name in names:
        col = sample.column(name) if sample is not None and name in sample.column_names else None
        t = reader.column_type(name)
        if not (pa.types.is_string(t) or pa.types.is_large_string(t) or pa.types.is_integer(t)
                or pa.types.is_dictionary(t)):
            col = None  # dates, floats, nested: name hints only
        else:
            checked += 1
        findings += scan_column(name, col, min_share)
    findings.sort(key=lambda f: (LEVEL_ORDER[f.level], names.index(f.column)))
    return PiiReport(reader.source.url, sample.num_rows if sample is not None else 0, checked, findings)


def run_scan(url: str, storage_options: dict | None = None, as_of=None, rows: int = SAMPLE_ROWS) -> PiiReport:
    from .reader import ParquetReader
    from .source import resolve

    with ParquetReader(resolve(url, storage_options or {}, as_of=as_of), cache_blocks=1) as reader:
        return scan(reader, rows)


def format_text(report: PiiReport, only_flagged: bool = False) -> str:
    lines = [f"PII scan: {report.source}", report.summary(), ""]
    shown = report.flagged if only_flagged else report.findings
    for f in shown:
        share = f" {f.share:.0%} of {f.checked:,} values," if f.by_values else ""
        ex = f"  e.g. {', '.join(f.examples)}" if f.examples else ""
        lines.append(f"[{f.level:>6}] {f.column}: {f.label} ({share.strip(' ,') + ', ' if share else ''}"
                     f"found by {f.how}){ex}")
    if not shown and report.findings:
        lines.append("Only low-confidence findings (column names); run without --only-problems to see them.")
    return "\n".join(lines).rstrip()
