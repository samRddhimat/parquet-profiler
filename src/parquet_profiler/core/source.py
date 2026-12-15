"""Resolve a user-supplied path or URL to an fsspec filesystem.

Supported out of the box: local paths and ``file://``. With the optional extras
installed: ``s3://`` (s3fs), ``gs://``/``gcs://`` (gcsfs), ``abfs://``/``az://``
(adlfs), ``http(s)://`` (aiohttp) and anything else fsspec knows about.

Files inside a container are opened like any other path once the container's
filesystem is reachable: mount it as a volume, or point at the host path Docker
exposes (see the README).
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Any

from fsspec.core import url_to_fs

LOCAL_PROTOCOLS = {"file", "local"}


@dataclass
class Source:
    """A Parquet file location: the fsspec filesystem plus the path inside it."""

    url: str
    fs: Any
    fs_path: str
    storage_options: dict = field(default_factory=dict)

    @property
    def protocols(self) -> tuple[str, ...]:
        proto = self.fs.protocol
        return tuple(proto) if isinstance(proto, (tuple, list)) else (proto,)

    @property
    def is_local(self) -> bool:
        return bool(LOCAL_PROTOCOLS.intersection(self.protocols))

    @property
    def display_name(self) -> str:
        return self.fs_path.rstrip("/").rsplit("/", 1)[-1] or self.url

    @property
    def full_url(self) -> str:
        """Path with protocol, as DuckDB's fsspec bridge expects it."""
        if self.is_local:
            return self.fs_path
        return self.fs.unstrip_protocol(self.fs_path)

    def open(self):
        # Large block size + "readahead" cache keeps remote range requests few and small.
        kwargs = {} if self.is_local else {"block_size": 4 * 1024 * 1024, "cache_type": "readahead"}
        return self.fs.open(self.fs_path, "rb", **kwargs)

    def size(self) -> int | None:
        try:
            return int(self.fs.size(self.fs_path))
        except Exception:  # noqa: BLE001 - size is informational only
            return None


def resolve(url: str, storage_options: dict | None = None) -> Source:
    """Turn ``url`` (local path, s3://..., gs://..., https://...) into a :class:`Source`."""
    url = url.strip()
    if "://" not in url:
        url = os.path.abspath(os.path.expanduser(url))
    opts = dict(storage_options or {})
    fs, fs_path = url_to_fs(url, **opts)
    return Source(url=url, fs=fs, fs_path=fs_path, storage_options=opts)
