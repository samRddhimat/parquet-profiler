"""Saved connections to object stores: Amazon S3, MinIO (or any S3-compatible store), GCS and Azure.

A connection is a name, a kind and its settings. It turns into the fsspec
``storage_options`` used to open ``s3://``, ``gs://`` or ``abfs://`` URLs.

Secrets (keys, passwords, SAS tokens) are never written to the settings file:

* typed into the app, they go to the operating system's keychain through
  ``keyring`` (macOS Keychain, Windows Credential Locker, Secret Service /
  KWallet on Linux);
* or the field holds ``env:NAME`` and the value is read from environment
  variable ``NAME`` each time;
* with no usable keychain, a typed secret is kept in memory for this session
  only, and you are asked again next time.

Leave the key fields empty to use each library's usual credential chain
(``AWS_ACCESS_KEY_ID`` / ``~/.aws``, ``gcloud auth``, ``az login``).
"""

from __future__ import annotations

import json
import os
import re
import sys
from dataclasses import dataclass, field
from typing import Any

SERVICE = "parquet-profiler"
ENV_PREFIX = "env:"


@dataclass(frozen=True)
class FieldSpec:
    key: str
    label: str
    kind: str = "text"  # text | secret | bool | choice | file
    default: Any = ""
    help: str = ""
    choices: tuple[str, ...] = ()


KINDS: dict[str, str] = {
    "minio": "MinIO / S3-compatible",
    "s3": "Amazon S3",
    "gcs": "Google Cloud Storage",
    "azure": "Azure Blob / Data Lake",
}

# URL schemes each kind serves
PROTOCOLS: dict[str, tuple[str, ...]] = {
    "minio": ("s3", "s3a"),
    "s3": ("s3", "s3a"),
    "gcs": ("gs", "gcs"),
    "azure": ("abfs", "abfss", "az"),
}

EXAMPLE_URL: dict[str, str] = {
    "minio": "s3://my-bucket/path/file.parquet",
    "s3": "s3://my-bucket/path/file.parquet",
    "gcs": "gs://my-bucket/path/file.parquet",
    "azure": "abfs://container/path/file.parquet",
}

FIELDS: dict[str, tuple[FieldSpec, ...]] = {
    "minio": (
        FieldSpec("endpoint", "Endpoint (host:port)", default="localhost:9000",
                  help="The S3 API port (9000 by default), not the web console (9001)."),
        FieldSpec("https", "Use HTTPS", "bool", False, "Off for a local MinIO in Docker (http://)."),
        FieldSpec("verify", "Verify TLS certificate", "bool", True, "Turn off only for self-signed test certificates."),
        FieldSpec("path_style", "Path-style addressing", "bool", True,
                  "http://host/bucket/key instead of http://bucket.host/key. MinIO needs this."),
        FieldSpec("region", "Region", default="us-east-1"),
        FieldSpec("access_key", "Access key", "secret", help="MinIO user or access key."),
        FieldSpec("secret_key", "Secret key", "secret", help="MinIO password or secret key."),
    ),
    "s3": (
        FieldSpec("profile", "AWS profile", help="A profile from ~/.aws/credentials. Empty: default chain."),
        FieldSpec("region", "Region"),
        FieldSpec("access_key", "Access key ID", "secret"),
        FieldSpec("secret_key", "Secret access key", "secret"),
        FieldSpec("session_token", "Session token", "secret"),
        FieldSpec("anon", "Anonymous (public bucket)", "bool", False),
        FieldSpec("requester_pays", "Requester pays", "bool", False),
    ),
    "gcs": (
        FieldSpec("project", "Project"),
        FieldSpec("token_file", "Service account JSON", "file",
                  help="Empty: use gcloud application-default credentials."),
        FieldSpec("anon", "Anonymous (public bucket)", "bool", False),
    ),
    "azure": (
        FieldSpec("account_name", "Storage account"),
        FieldSpec("account_key", "Account key", "secret"),
        FieldSpec("sas_token", "SAS token", "secret"),
        FieldSpec("connection_string", "Connection string", "secret"),
        FieldSpec("default_credential", "Use az login / managed identity", "bool", False,
                  "Sign in with DefaultAzureCredential when no key is given."),
    ),
}


class ConnectionSettingsError(Exception):
    """A connection's settings cannot be turned into storage options."""


def secret_fields(kind: str) -> list[str]:
    return [f.key for f in FIELDS[kind] if f.kind == "secret"]


@dataclass
class Connection:
    name: str
    kind: str
    settings: dict[str, Any] = field(default_factory=dict)  # never holds typed secrets

    def __post_init__(self):
        if self.kind not in KINDS:
            raise ValueError(f"Unknown connection kind: {self.kind}")
        if not self.name.strip():
            raise ValueError("A connection needs a name")

    def value(self, key: str):
        spec = next(f for f in FIELDS[self.kind] if f.key == key)
        return self.settings.get(key, spec.default)

    def serves(self, url: str) -> bool:
        proto = url.split("://", 1)[0].lower() if "://" in url else ""
        return proto in PROTOCOLS[self.kind]

    def to_json(self) -> dict:
        safe = {k: v for k, v in self.settings.items()
                if k not in secret_fields(self.kind) or (isinstance(v, str) and v.startswith(ENV_PREFIX))}
        return {"name": self.name, "kind": self.kind, "settings": safe}

    @classmethod
    def from_json(cls, d: dict) -> "Connection":
        return cls(str(d["name"]), str(d["kind"]), dict(d.get("settings") or {}))


# --------------------------------------------------------------------- secrets
class SecretStore:
    """Keychain-backed secrets, with an in-memory fallback when no keychain is usable."""

    def __init__(self, backend: Any | None = "auto"):
        self._memory: dict[tuple[str, str], str] = {}
        self._kr = None
        if backend == "auto":
            backend = _default_keyring()
        self._kr = backend

    @property
    def persistent(self) -> bool:
        """True when secrets survive a restart (a real keychain is in use)."""
        return self._kr is not None

    @property
    def backend_name(self) -> str:
        if self._kr is None:
            return "memory only (no keychain found)"
        kr = getattr(self._kr, "get_keyring", None)
        return type(kr()).__name__ if kr else type(self._kr).__name__

    @staticmethod
    def _user(conn: str, key: str) -> str:
        return f"{conn}/{key}"

    def get(self, conn: str, key: str) -> str | None:
        if (conn, key) in self._memory:
            return self._memory[(conn, key)]
        if self._kr is not None:
            try:
                return self._kr.get_password(SERVICE, self._user(conn, key))
            except Exception:  # noqa: BLE001 - locked keychain etc.
                return None
        return None

    def set(self, conn: str, key: str, value: str | None) -> None:
        if not value:
            self.delete(conn, key)
            return
        if self._kr is not None:
            try:
                self._kr.set_password(SERVICE, self._user(conn, key), value)
                self._memory.pop((conn, key), None)
                return
            except Exception:  # noqa: BLE001 - fall back to this session only
                pass
        self._memory[(conn, key)] = value

    def delete(self, conn: str, key: str) -> None:
        self._memory.pop((conn, key), None)
        if self._kr is not None:
            try:
                self._kr.delete_password(SERVICE, self._user(conn, key))
            except Exception:  # noqa: BLE001 - nothing stored
                pass


def _default_keyring():
    try:
        import keyring
        from keyring.backends import fail
    except Exception:  # noqa: BLE001 - keyring not installed
        return None
    try:
        kr = keyring.get_keyring()
        if isinstance(kr, fail.Keyring) or getattr(kr, "priority", 1) <= 0:
            return None
        backends = getattr(kr, "backends", None)  # ChainerBackend with nothing usable
        if backends is not None and not backends:
            return None
    except Exception:  # noqa: BLE001
        return None
    return keyring


# ----------------------------------------------------------------------- store
def default_config_dir() -> str:
    env = os.environ.get("PARQUET_PROFILER_CONFIG_DIR")
    if env:
        return env
    if os.name == "nt":
        base = os.environ.get("APPDATA") or os.path.expanduser("~")
    elif sys.platform == "darwin":
        base = os.path.expanduser("~/Library/Application Support")
    else:
        base = os.environ.get("XDG_CONFIG_HOME") or os.path.expanduser("~/.config")
    return os.path.join(base, "parquet-profiler")


class ConnectionStore:
    """Connections kept in ``connections.json`` (no secrets) plus a :class:`SecretStore`."""

    def __init__(self, path: str | None = None, secrets: SecretStore | None = None):
        self.path = path or os.path.join(default_config_dir(), "connections.json")
        self.secrets = secrets if secrets is not None else SecretStore()
        self._items: dict[str, Connection] = {}
        self.load()

    def load(self) -> None:
        self._items = {}
        try:
            with open(self.path, encoding="utf-8") as f:
                data = json.load(f)
        except FileNotFoundError:
            return
        except (OSError, ValueError):
            return
        for d in data.get("connections", []):
            try:
                c = Connection.from_json(d)
            except Exception:  # noqa: BLE001 - skip damaged entries
                continue
            self._items[c.name] = c

    def _write(self) -> None:
        os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
        tmp = self.path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"version": 1, "connections": [c.to_json() for c in self._items.values()]}, f, indent=2)
        os.replace(tmp, self.path)

    def names(self) -> list[str]:
        return sorted(self._items, key=str.lower)

    def get(self, name: str) -> Connection | None:
        return self._items.get(name)

    def __contains__(self, name: str) -> bool:
        return name in self._items

    def for_url(self, url: str) -> list[Connection]:
        return [self._items[n] for n in self.names() if self._items[n].serves(url)]

    def save(self, conn: Connection, secrets: dict[str, str | None] | None = None, old_name: str | None = None) -> None:
        """Add or replace ``conn``. ``secrets`` maps secret fields to typed values
        (``None`` keeps what is stored, ``""`` clears it). ``env:NAME`` values are
        kept in the settings file instead."""
        secrets = dict(secrets or {})
        if old_name and old_name != conn.name and old_name in self._items:
            for key in secret_fields(self._items[old_name].kind):
                v = self.secrets.get(old_name, key)
                if v and key not in secrets:
                    secrets[key] = v
            self.delete(old_name)
        settings = dict(conn.settings)
        for key in secret_fields(conn.kind):
            v = secrets.get(key)
            if v is None:
                continue
            if v.startswith(ENV_PREFIX):
                settings[key] = v
                self.secrets.delete(conn.name, key)
            else:
                settings.pop(key, None)
                self.secrets.set(conn.name, key, v)
        conn.settings = settings
        self._items[conn.name] = conn
        self._write()

    def delete(self, name: str) -> None:
        conn = self._items.pop(name, None)
        if conn is not None:
            for key in secret_fields(conn.kind):
                self.secrets.delete(name, key)
            self._write()

    def secret(self, conn: Connection, key: str) -> str | None:
        """A secret's value: ``env:NAME`` read now, else the keychain / session memory."""
        ref = conn.settings.get(key)
        if isinstance(ref, str) and ref.startswith(ENV_PREFIX):
            var = ref[len(ENV_PREFIX):].strip()
            val = os.environ.get(var)
            if val is None:
                raise ConnectionSettingsError(f"Connection '{conn.name}': environment variable {var} is not set")
            return val
        return self.secrets.get(conn.name, key)

    def has_secret(self, conn: Connection, key: str) -> bool:
        ref = conn.settings.get(key)
        if isinstance(ref, str) and ref.startswith(ENV_PREFIX):
            return True
        return bool(self.secrets.get(conn.name, key))

    def storage_options(self, name_or_conn: str | Connection) -> dict:
        conn = self.get(name_or_conn) if isinstance(name_or_conn, str) else name_or_conn
        if conn is None:
            raise ConnectionSettingsError(f"No saved connection called '{name_or_conn}'")
        secrets = {k: self.secret(conn, k) for k in secret_fields(conn.kind)}
        return storage_options(conn, secrets)


# --------------------------------------------------------------- fsspec options
S3FS_MIN = (2023, 12)
S3FS_FIX = 'python -m pip install --upgrade "s3fs>=2023.12" "fsspec>=2023.12"'


def check_s3fs() -> None:
    """Fail with a clear message when s3fs is missing or too old for custom endpoints.

    pip sometimes settles on s3fs 0.4.x (from 2020) when it can't match s3fs to the
    installed fsspec; that release passes ``endpoint_url`` to botocore and fails with
    "Session.__init__() got an unexpected keyword argument 'endpoint_url'".
    """
    try:
        import s3fs
    except ImportError as exc:
        raise ConnectionSettingsError(f"s3:// needs the s3fs package. Install it with: {S3FS_FIX}") from exc
    nums = [int(x) for x in re.findall(r"\d+", getattr(s3fs, "__version__", "0"))[:2]] + [0, 0]
    if tuple(nums[:2]) < S3FS_MIN:
        raise ConnectionSettingsError(
            f"s3fs {s3fs.__version__} is too old for MinIO and custom endpoints. Update it with: {S3FS_FIX}")

def normalize_endpoint(endpoint: str, https: bool) -> str:
    """``localhost:9000`` + https flag -> ``http://localhost:9000``; a given scheme wins."""
    e = (endpoint or "").strip().rstrip("/")
    if not e:
        raise ConnectionSettingsError("Enter the MinIO endpoint, for example localhost:9000")
    if re.match(r"^https?://", e, re.I):
        return e
    return ("https://" if https else "http://") + e


def storage_options(conn: Connection, secrets: dict[str, str | None] | None = None) -> dict:
    """fsspec ``storage_options`` for ``conn`` (s3fs, gcsfs or adlfs keywords)."""
    s = {f.key: conn.settings.get(f.key, f.default) for f in FIELDS[conn.kind]}
    secrets = {k: v for k, v in (secrets or {}).items() if v}
    opts: dict[str, Any] = {}
    if conn.kind in ("s3", "minio"):
        if secrets.get("access_key"):
            opts["key"] = secrets["access_key"]
        if secrets.get("secret_key"):
            opts["secret"] = secrets["secret_key"]
        if secrets.get("session_token"):
            opts["token"] = secrets["session_token"]
        client: dict[str, Any] = {}
        if s.get("region"):
            client["region_name"] = s["region"]
        if conn.kind == "minio":
            opts["endpoint_url"] = normalize_endpoint(s["endpoint"], bool(s["https"]))
            if not s.get("verify", True):
                client["verify"] = False
            if s.get("path_style", True):
                opts["config_kwargs"] = {"s3": {"addressing_style": "path"}}
        else:
            if s.get("profile"):
                opts["profile"] = s["profile"]
            if s.get("anon"):
                opts["anon"] = True
            if s.get("requester_pays"):
                opts["requester_pays"] = True
        if client:
            opts["client_kwargs"] = client
    elif conn.kind == "gcs":
        if s.get("project"):
            opts["project"] = s["project"]
        if s.get("anon"):
            opts["token"] = "anon"
        elif s.get("token_file"):
            opts["token"] = os.path.expanduser(s["token_file"])
    elif conn.kind == "azure":
        if s.get("account_name"):
            opts["account_name"] = s["account_name"]
        for key in ("account_key", "sas_token", "connection_string"):
            if secrets.get(key):
                opts[key] = secrets[key]
        if s.get("default_credential") and not any(k in opts for k in ("account_key", "sas_token", "connection_string")):
            opts["anon"] = False  # adlfs then signs in with DefaultAzureCredential
    return opts


def merge_options(base: dict, extra: dict | None) -> dict:
    """``base`` with ``extra`` laid over it (nested dicts merged)."""
    out = dict(base)
    for k, v in (extra or {}).items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = merge_options(out[k], v)
        else:
            out[k] = v
    return out


def redact(opts: dict) -> dict:
    """Storage options safe to show or log: secrets replaced by ``***``."""
    hidden = {"key", "secret", "token", "account_key", "sas_token", "connection_string", "password",
              "aws_secret_access_key", "aws_session_token"}
    out = {}
    for k, v in opts.items():
        if isinstance(v, dict):
            out[k] = redact(v)
        elif k in hidden and v and not (k == "token" and v in ("anon", "google_default")):
            out[k] = "***"
        else:
            out[k] = v
    return out


def check_connection(opts: dict, protocol: str, path: str = "") -> str:
    """List ``path`` (or the buckets) with ``opts``; returns a short report. Raises on failure."""
    import fsspec

    if protocol in ("s3", "s3a"):
        check_s3fs()
    fs = fsspec.filesystem(protocol, skip_instance_cache=True, **opts)
    entries = fs.ls(path, detail=False)
    names = [e.rstrip("/").rsplit("/", 1)[-1] for e in entries]
    what = "items" if path else "buckets/containers"
    shown = ", ".join(names[:8]) + (" …" if len(names) > 8 else "")
    return f"Connected. {len(names)} {what} found" + (f": {shown}" if names else ".")
