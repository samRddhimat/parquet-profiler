"""Generate a sample Parquet file for trying the profiler.

Writes in chunks with ParquetWriter, so even very large files use little memory.

    python scripts/make_sample.py --rows 5000000 --out data/sample.parquet
"""

from __future__ import annotations

import argparse
import os
from datetime import datetime, timedelta

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

CITIES = ["Chennai", "Bengaluru", "Mumbai", "Delhi", "Pune", "Tiruchirappalli", "London", "New York"]
CATEGORIES = ["electronics", "grocery", "fashion", "books", "toys", "sports"]
TAGS = ["new", "sale", "gift", "bulk", "return", "vip"]
TIER = ["A+", "A", "B+", "B", "C", "D"]

SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("customer", pa.string()),
        pa.field("category", pa.dictionary(pa.int8(), pa.string())),
        pa.field("amount", pa.float64()),
        pa.field("quantity", pa.int32()),
        pa.field("is_member", pa.bool_()),
        pa.field("created_at", pa.timestamp("ms")),
        pa.field("tags", pa.list_(pa.string())),
        pa.field("tier", pa.list_(pa.string())),
        pa.field("address", pa.struct([("city", pa.string()), ("zip", pa.string())])),
        pa.field("always_null", pa.string()),
        pa.field("constant", pa.string()),
    ]
)


def make_chunk(start: int, n: int, rng: np.random.Generator) -> pa.Table:
    ids = np.arange(start, start + n, dtype=np.int64)
    amount = np.round(rng.gamma(2.0, 50.0, n), 2)
    amount_mask = rng.random(n) < 0.05  # 5% nulls
    base = datetime(2024, 1, 1)
    created = [base + timedelta(seconds=int(s)) for s in rng.integers(0, 3600 * 24 * 365, n)]
    n_tags = rng.integers(0, 4, n)
    tags = [list(rng.choice(TAGS, k, replace=False)) if k else [] for k in n_tags]
    tier = [list(rng.choice(TIER, k, replace=False)) if k else [] for k in n_tags]
    cities = rng.choice(CITIES, n)
    zips = rng.integers(10000, 99999, n).astype(str)
    customer = np.char.add("cust_", rng.integers(0, max(1000, n // 3), n).astype(str))
    return pa.table(
        {
            "id": ids,
            "customer": customer,
            "category": pa.array(rng.choice(CATEGORIES, n)).dictionary_encode().cast(SCHEMA.field("category").type),
            "amount": pa.array(amount, mask=amount_mask),
            "quantity": rng.integers(1, 20, n).astype(np.int32),
            "is_member": rng.random(n) < 0.3,
            "created_at": pa.array(created, type=pa.timestamp("ms")),
            "tags": pa.array(tags, type=pa.list_(pa.string())),
            "tier": pa.array(tier, type=pa.list_(pa.string())),
            "address": pa.StructArray.from_arrays(
                [pa.array(cities), pa.array(zips)], names=["city", "zip"]
            ),
            "always_null": pa.nulls(n, pa.string()),
            "constant": pa.array(["v1"] * n),
        },
        schema=SCHEMA,
    )


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--rows", type=int, default=1_000_000)
    p.add_argument("--row-group-size", type=int, default=100_000)
    p.add_argument("--chunk", type=int, default=100_000, help="rows generated per write")
    p.add_argument("--compression", default="zstd")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--out", default="data/sample.parquet")
    args = p.parse_args()

    os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
    rng = np.random.default_rng(args.seed)
    with pq.ParquetWriter(args.out, SCHEMA, compression=args.compression) as w:
        written = 0
        while written < args.rows:
            n = min(args.chunk, args.rows - written)
            w.write_table(make_chunk(written, n, rng), row_group_size=args.row_group_size)
            written += n
    md = pq.ParquetFile(args.out).metadata
    print(f"Wrote {args.out}: {md.num_rows:,} rows, {md.num_row_groups} row groups, "
          f"{os.path.getsize(args.out) / 1e6:.1f} MB")


if __name__ == "__main__":
    main()
