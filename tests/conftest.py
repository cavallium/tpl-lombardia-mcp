"""Shared test fixtures, mock HTTP context manager, and async stream doubles."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import httpx
import pytest

from tpl_lombardia_mcp.config import Config
from tpl_lombardia_mcp.http_client import HttpClient

_TPL_ENV_VARS = (
    "TPL_LOMBARDIA_CACHE_DIR",
    "TPL_LOMBARDIA_ENABLE_BUSONE",
    "TPL_LOMBARDIA_GTFS_TTL_HOURS",
    "TPL_LOMBARDIA_HTTP_TIMEOUT",
    "TPL_LOMBARDIA_GTFS_DOWNLOAD_TIMEOUT",
    "XDG_CACHE_HOME",
)


def make_config(tmp_path: Path, **overrides: Any) -> Config:
    """Create a deterministic Config rooted under ``tmp_path`` with optional field overrides."""
    defaults: dict[str, Any] = {
        "cache_dir": tmp_path / "cache",
        "enable_busone": True,
        "gtfs_ttl_hours": 24.0,
        "http_timeout": 5.0,
        "gtfs_download_timeout": 10.0,
    }
    defaults.update(overrides)
    return Config(**defaults)


@asynccontextmanager
async def open_mock_http(
    handler: Callable[[httpx.Request], httpx.Response],
    *,
    config: Config | None = None,
    tmp_path: Path | None = None,
    **config_overrides: Any,
) -> AsyncIterator[HttpClient]:
    """Yield an ``HttpClient`` backed by ``httpx.MockTransport`` and close both clients on exit."""
    if config is None:
        if tmp_path is None:
            raise ValueError("open_mock_http requires either config or tmp_path.")
        resolved_config = make_config(tmp_path, **config_overrides)
    else:
        if config_overrides:
            raise ValueError("Cannot pass both config and config_overrides to open_mock_http.")
        resolved_config = config

    raw_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    http = HttpClient(resolved_config, client=raw_client)
    try:
        yield http
    finally:
        await http.aclose()
        await raw_client.aclose()


class ChunkStream(httpx.AsyncByteStream):
    """Async byte stream yielding an explicit sequence of byte chunks without Content-Length."""

    def __init__(self, chunks: Sequence[bytes]) -> None:
        self._chunks = list(chunks)

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for chunk in self._chunks:
            yield chunk


class FailingStream(httpx.AsyncByteStream):
    """Async byte stream that yields an initial chunk and then raises ``exc``."""

    def __init__(self, exc: BaseException, *, initial_chunk: bytes = b"partial") -> None:
        self._exc = exc
        self._initial_chunk = initial_chunk

    async def __aiter__(self) -> AsyncIterator[bytes]:
        if self._initial_chunk:
            yield self._initial_chunk
        raise self._exc


@pytest.fixture
def clean_tpl_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Clear all ``TPL_LOMBARDIA_*`` and ``XDG_CACHE_HOME`` env vars so host state never leaks."""
    for var in _TPL_ENV_VARS:
        monkeypatch.delenv(var, raising=False)
    for var in list(os.environ):
        if var.startswith("TPL_LOMBARDIA_"):
            monkeypatch.delenv(var, raising=False)
