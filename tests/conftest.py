import os
import socket
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
# keep saved connections made by tests out of the real settings folder
os.environ["PARQUET_PROFILER_CONFIG_DIR"] = os.path.join(
    __import__("tempfile").mkdtemp(prefix="pp-test-config-"), "parquet-profiler")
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


# ------------------------------------------------------------- live S3 API
def _free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="session")
def s3_endpoint():
    """A MinIO-like S3 endpoint: a real MinIO from PP_MINIO_* variables, else moto's server."""
    pytest.importorskip("s3fs")
    # a corporate HTTP(S)_PROXY must not catch requests to the local server
    no_proxy = ",".join(filter(None, [os.environ.get("NO_PROXY", ""), "localhost,127.0.0.1"]))
    os.environ["NO_PROXY"] = os.environ["no_proxy"] = no_proxy
    if os.environ.get("PP_MINIO_ENDPOINT"):
        yield (os.environ["PP_MINIO_ENDPOINT"], os.environ.get("PP_MINIO_ACCESS_KEY", "minioadmin"),
               os.environ.get("PP_MINIO_SECRET_KEY", "minioadmin"))
        return
    moto_server = pytest.importorskip("moto.server")
    port = _free_port()
    server = moto_server.ThreadedMotoServer(ip_address="127.0.0.1", port=port)
    server.start()
    try:
        yield f"127.0.0.1:{port}", "testing-key", "testing-secret"
    finally:
        server.stop()


@pytest.fixture(scope="session")
def minio_bucket(s3_endpoint, tmp_path_factory):
    import s3fs

    endpoint, ak, sk = s3_endpoint
    from parquet_profiler.core.connections import Connection, storage_options

    conn = Connection("docker-minio", "minio", {"endpoint": endpoint})
    opts = storage_options(conn, {"access_key": ak, "secret_key": sk})
    fs = s3fs.S3FileSystem(skip_instance_cache=True, **opts)
    bucket = "pp-test-lake"  # created and removed again by the tests
    if not fs.exists(bucket):
        # no LocationConstraint: AWS (and moto) reject "us-east-1" there, MinIO doesn't mind either way
        no_region = {k: v for k, v in opts.items() if k != "client_kwargs"}
        s3fs.S3FileSystem(skip_instance_cache=True, **no_region).mkdir(bucket)
    tmp = tmp_path_factory.mktemp("upload")
    for year, ids in ((2023, range(0, 50)), (2024, range(50, 120))):
        p = tmp / f"y{year}.parquet"
        pq.write_table(pa.table({"id": list(ids), "v": [float(i) for i in ids]}), p, row_group_size=25)
        fs.put(str(p), f"{bucket}/sales/year={year}/part-0.parquet")
    fs.put(str(tmp / "y2023.parquet"), f"{bucket}/single.parquet")
    fs.pipe(f"{bucket}/sales/_SUCCESS", b"")
    yield opts, bucket
    fs.rm(bucket, recursive=True)
