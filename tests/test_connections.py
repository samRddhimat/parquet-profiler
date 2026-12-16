"""Saved connections, secrets handling and MinIO (S3-compatible) access.

The MinIO tests run against moto's S3 server, which speaks the same S3 API on
a local http:// endpoint with path-style addressing, exactly like MinIO in
Docker. To also run them against a real MinIO, set::

    PP_MINIO_ENDPOINT=localhost:9000 PP_MINIO_ACCESS_KEY=minioadmin PP_MINIO_SECRET_KEY=minioadmin
"""

import json
import os

import pytest

from parquet_profiler.core.connections import (
    Connection,
    ConnectionSettingsError,
    ConnectionStore,
    SecretStore,
    check_connection,
    merge_options,
    normalize_endpoint,
    redact,
    storage_options,
)


class FakeKeyring:
    """Stands in for the ``keyring`` module (the OS keychain)."""

    def __init__(self):
        self.data = {}

    def get_password(self, service, user):
        return self.data.get((service, user))

    def set_password(self, service, user, value):
        self.data[(service, user)] = value

    def delete_password(self, service, user):
        self.data.pop((service, user), None)


@pytest.fixture
def store(tmp_path):
    kr = FakeKeyring()
    return ConnectionStore(str(tmp_path / "connections.json"), SecretStore(kr)), kr


def test_minio_options():
    c = Connection("local", "minio", {"endpoint": "localhost:9000"})
    opts = storage_options(c, {"access_key": "ak", "secret_key": "sk"})
    assert opts == {
        "key": "ak", "secret": "sk", "endpoint_url": "http://localhost:9000",
        "client_kwargs": {"region_name": "us-east-1"},
        "config_kwargs": {"s3": {"addressing_style": "path"}},
    }
    c = Connection("tls", "minio", {"endpoint": "minio.lan:9000", "https": True, "verify": False, "path_style": False})
    opts = storage_options(c)
    assert opts["endpoint_url"] == "https://minio.lan:9000"
    assert opts["client_kwargs"]["verify"] is False and "config_kwargs" not in opts
    assert normalize_endpoint("http://minio:9000/", True) == "http://minio:9000"  # a typed scheme wins
    with pytest.raises(ConnectionSettingsError):
        normalize_endpoint("", False)


def test_other_kinds_options():
    assert storage_options(Connection("a", "s3", {"profile": "dev", "region": "eu-west-1"})) == {
        "profile": "dev", "client_kwargs": {"region_name": "eu-west-1"}}
    assert storage_options(Connection("p", "s3", {"anon": True})) == {"anon": True}
    assert storage_options(Connection("g", "gcs", {"project": "p", "token_file": "/k.json"})) == {
        "project": "p", "token": "/k.json"}
    assert storage_options(Connection("z", "azure", {"account_name": "acct"}), {"sas_token": "sv=1"}) == {
        "account_name": "acct", "sas_token": "sv=1"}
    assert storage_options(Connection("z", "azure", {"account_name": "acct", "default_credential": True})) == {
        "account_name": "acct", "anon": False}


def test_secrets_never_written_to_file(store):
    st, kr = store
    st.save(Connection("minio-local", "minio", {"endpoint": "localhost:9000"}),
            {"access_key": "minioadmin", "secret_key": "s3cr3t-value"})
    text = open(st.path).read()
    assert "s3cr3t-value" not in text and "minioadmin" not in text
    assert ("parquet-profiler", "minio-local/secret_key") in kr.data
    # a fresh store (app restart) gets them back from the keychain
    st2 = ConnectionStore(st.path, SecretStore(kr))
    opts = st2.storage_options("minio-local")
    assert opts["key"] == "minioadmin" and opts["secret"] == "s3cr3t-value"
    # None keeps the stored secret, "" clears it
    st2.save(Connection("minio-local", "minio", {"endpoint": "localhost:9001"}), {"access_key": None, "secret_key": ""})
    opts = st2.storage_options("minio-local")
    assert opts["key"] == "minioadmin" and "secret" not in opts
    st2.delete("minio-local")
    assert not kr.data and st2.names() == []


def test_env_reference(store, monkeypatch):
    st, kr = store
    st.save(Connection("ci", "minio", {}), {"access_key": "env:PP_TEST_AK", "secret_key": "env:PP_TEST_SK"})
    data = json.load(open(st.path))
    assert data["connections"][0]["settings"]["secret_key"] == "env:PP_TEST_SK"  # reference, not value
    assert not kr.data
    with pytest.raises(ConnectionSettingsError, match="PP_TEST_AK"):
        st.storage_options("ci")
    monkeypatch.setenv("PP_TEST_AK", "ak")
    monkeypatch.setenv("PP_TEST_SK", "sk")
    assert st.storage_options("ci")["secret"] == "sk"


def test_without_keychain_secrets_stay_in_memory(tmp_path):
    st = ConnectionStore(str(tmp_path / "c.json"), SecretStore(None))
    assert not st.secrets.persistent
    st.save(Connection("m", "minio", {}), {"secret_key": "only-this-session"})
    assert st.storage_options("m")["secret"] == "only-this-session"
    assert "only-this-session" not in open(st.path).read()
    assert "secret" not in ConnectionStore(st.path, SecretStore(None)).storage_options("m")


def test_rename_moves_secrets(store):
    st, kr = store
    st.save(Connection("old", "s3", {}), {"secret_key": "sk"})
    st.save(Connection("new", "s3", {}), {}, old_name="old")
    assert st.names() == ["new"]
    assert st.storage_options("new")["secret"] == "sk"
    assert ("parquet-profiler", "old/secret_key") not in kr.data


def test_for_url_and_helpers(store):
    st, _ = store
    st.save(Connection("m", "minio", {}))
    st.save(Connection("g", "gcs", {}))
    assert [c.name for c in st.for_url("s3://b/k.parquet")] == ["m"]
    assert [c.name for c in st.for_url("gs://b/k.parquet")] == ["g"]
    assert merge_options({"client_kwargs": {"region_name": "x"}}, {"client_kwargs": {"verify": False}}) == {
        "client_kwargs": {"region_name": "x", "verify": False}}
    assert redact({"key": "a", "secret": "b", "endpoint_url": "u", "token": "anon"}) == {
        "key": "***", "secret": "***", "endpoint_url": "u", "token": "anon"}


def test_minio_check_connection(minio_bucket):
    opts, bucket = minio_bucket
    msg = check_connection(opts, "s3")
    assert msg.startswith("Connected.") and bucket in msg
    assert "single.parquet" in check_connection(opts, "s3", bucket)


def test_minio_open_file_and_dataset(minio_bucket, tmp_path):
    from parquet_profiler.core.profile import ColumnProfiler
    from parquet_profiler.core.query import QueryEngine, SortKey, ViewSpec
    from parquet_profiler.core.reader import ParquetReader
    from parquet_profiler.core.source import resolve

    opts, bucket = minio_bucket
    with ParquetReader(resolve(f"s3://{bucket}/single.parquet", opts)) as r:
        assert r.num_rows == 50 and r.cell(49, 0) == 49

    with ParquetReader(resolve(f"s3://{bucket}/sales/", opts), block_size=10) as r:
        assert r.source.is_dataset and r.num_files == 2
        assert r.num_rows == 120 and r.all_columns == ["id", "v", "year"]
        assert [r.cell(i, 0) for i in (0, 49, 50, 119)] == [0, 49, 50, 119]
        assert r.cell(60, 2) == 2024
        # DuckDB filters and sorts read through the same s3fs filesystem
        e = QueryEngine(r.source, r.all_columns, temp_root=str(tmp_path))
        try:
            res = e.run(ViewSpec("year = 2024 AND id < 55", (SortKey("id", False),)), ["id", "year"])
            assert [res.cell(i, 0) for i in range(res.num_rows)] == [54, 53, 52, 51, 50]
            assert res.file_row(0) == 54
        finally:
            e.close()
        p = ColumnProfiler(r.source, metadata=r.metadata)
        try:
            assert p.profile("v", r.column_type("v")).metrics["Rows"] == 120
        finally:
            p.close()


def test_minio_wrong_secret_fails_clearly(s3_endpoint, minio_bucket):
    if not os.environ.get("PP_MINIO_ENDPOINT"):
        pytest.skip("moto accepts any key; only a real MinIO checks credentials")
    endpoint, ak, _ = s3_endpoint
    opts = storage_options(Connection("bad", "minio", {"endpoint": endpoint}), {"access_key": ak, "secret_key": "nope"})
    with pytest.raises(Exception):
        check_connection(opts, "s3")


def test_old_s3fs_gets_a_clear_message(monkeypatch):
    import sys
    import types

    from parquet_profiler.core import connections

    monkeypatch.setitem(sys.modules, "s3fs", types.SimpleNamespace(__version__="0.4.2"))
    with pytest.raises(ConnectionSettingsError, match="too old.*pip install --upgrade"):
        connections.check_s3fs()
    monkeypatch.setitem(sys.modules, "s3fs", types.SimpleNamespace(__version__="2025.3.0"))
    connections.check_s3fs()
