import os
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))


@pytest.fixture(scope="session")
def sample_path(tmp_path_factory):
    import numpy as np
    from make_sample import make_chunk, SCHEMA

    path = tmp_path_factory.mktemp("data") / "sample.parquet"
    rng = np.random.default_rng(0)
    # uneven row groups: 2500, 2500, 1234 rows -> exercises block boundaries
    with pq.ParquetWriter(path, SCHEMA) as w:
        start = 0
        for n in (2500, 2500, 1234):
            w.write_table(make_chunk(start, n, rng), row_group_size=n)
            start += n
    return str(path)


@pytest.fixture
def memory_url(sample_path):
    """Same file served from fsspec's in-memory filesystem, standing in for S3/GCS/HTTP."""
    import fsspec

    fs = fsspec.filesystem("memory")
    with open(sample_path, "rb") as f, fs.open("/bucket/sample.parquet", "wb") as out:
        out.write(f.read())
    yield "memory://bucket/sample.parquet"
    fs.rm("/bucket/sample.parquet")
