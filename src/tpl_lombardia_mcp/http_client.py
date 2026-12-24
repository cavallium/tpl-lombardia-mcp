"""Shared HTTP client with secure HTTPS-only redirects, bounded TTL cache, and streaming downloads."""

from __future__ import annotations

import asyncio
import contextlib
import json
import math
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any, BinaryIO

import httpx

from ._utils import ROME_TZ, UpstreamError, fold_text, haversine_km, rome_now
from .config import BUSONE_CLIENT_HEADER, BUSONE_USE_HEADER, Config

MAX_REDIRECTS = 5
_STREAM_BUFFER_BYTES = 256 * 1024


class TTLCache:
    """Bounded in-memory TTL cache using monotonic time with expired-first and oldest eviction."""

    def __init__(self, max_entries: int = 256) -> None:
        if isinstance(max_entries, bool) or not isinstance(max_entries, int):
            raise ValueError(f"max_entries must be an integer, got {max_entries!r}")
        if max_entries < 1:
            raise ValueError(f"max_entries must be >= 1, got {max_entries}")
        self.max_entries = max_entries
        self._store: OrderedDict[str, tuple[float, Any]] = OrderedDict()

    def get(self, key: str) -> Any | None:
        entry = self._store.get(key)
        if entry is None:
            return None
        expires_at, value = entry
        if time.monotonic() >= expires_at:
            self._store.pop(key, None)
            return None
        return value

    def set(self, key: str, value: Any, ttl_seconds: float) -> None:
        if isinstance(ttl_seconds, bool) or not math.isfinite(ttl_seconds) or ttl_seconds <= 0:
            self._store.pop(key, None)
            return
        now = time.monotonic()
        if key in self._store:
            self._store[key] = (now + ttl_seconds, value)
            self._store.move_to_end(key)
            return
        if len(self._store) >= self.max_entries:
            self._evict_expired(now)
        while len(self._store) >= self.max_entries:
            self._store.popitem(last=False)
        self._store[key] = (now + ttl_seconds, value)

    def clear(self) -> None:
        self._store.clear()

    def _evict_expired(self, now: float) -> None:
        expired_keys = [k for k, (expires_at, _) in self._store.items() if expires_at <= now]
        for k in expired_keys:
            self._store.pop(k, None)

    def __len__(self) -> int:
        return len(self._store)


def _validate_https_url(url: httpx.URL, *, source: str, is_redirect: bool = False) -> None:
    if url.scheme.lower() != "https":
        kind = "redirect target" if is_redirect else "URL"
        raise UpstreamError(
            source=source,
            message=f"Refusing non-HTTPS {kind}: scheme {url.scheme!r} is not allowed.",
            hint="Only HTTPS endpoints and HTTPS redirects are permitted.",
        )


def _encode_cache_param_value(val: Any) -> Any:
    if isinstance(val, (list, tuple)):
        return [type(val).__name__, [_encode_cache_param_value(item) for item in val]]
    return [type(val).__name__, str(val)]


def _normalize_cache_key(
    prefix: str,
    url: str,
    params: Mapping[str, Any] | Sequence[tuple[str, Any]] | None,
    headers: Mapping[str, str] | None,
) -> str:
    if params is None:
        norm_params: list[tuple[str, Any]] = []
    elif isinstance(params, Mapping):
        norm_params = sorted((str(k), _encode_cache_param_value(v)) for k, v in params.items())
    else:
        norm_params = [(str(k), _encode_cache_param_value(v)) for k, v in params]
    norm_headers = sorted((k.lower(), v) for k, v in (headers or {}).items())
    return f"{prefix}:{json.dumps([url, norm_params, norm_headers], separators=(',', ':'), sort_keys=True)}"


def _is_valid_cache_ttl(cache_ttl: float | None) -> bool:
    return cache_ttl is not None and not isinstance(cache_ttl, bool) and math.isfinite(cache_ttl) and cache_ttl > 0


def _reject_json_constant(constant: str) -> Any:
    raise ValueError(f"Non-standard JSON constant {constant!r} is not allowed.")


def _merge_headers(default_ua: str, headers: Mapping[str, str] | None) -> dict[str, str]:
    by_lower: dict[str, tuple[str, str]] = {}
    if headers:
        for k, v in headers.items():
            by_lower[k.lower()] = (k, v)
    if "user-agent" not in by_lower:
        by_lower["user-agent"] = ("User-Agent", default_ua)
    return dict(by_lower.values())


def _strip_headers_for_cross_origin_redirect(headers: dict[str, str]) -> dict[str, str]:
    blocked = {
        "authorization",
        "cookie",
        "proxy-authorization",
        "x-busone-client",
        "x-busone-use",
        "x-requested-with",
    }
    return {k: v for k, v in headers.items() if k.lower() not in blocked}


def _strip_body_headers(headers: dict[str, str]) -> dict[str, str]:
    blocked = {"content-length", "content-type", "transfer-encoding"}
    return {k: v for k, v in headers.items() if k.lower() not in blocked}


def _validate_max_bytes(max_bytes: int) -> None:
    if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes < 1:
        raise ValueError("max_bytes must be a positive integer.")


def _check_content_length(response: httpx.Response, max_bytes: int, source: str) -> None:
    raw_len = response.headers.get("content-length")
    if not raw_len:
        return
    try:
        declared = int(raw_len)
    except ValueError:
        return
    if declared > max_bytes:
        raise UpstreamError(
            source=source,
            message=f"Response Content-Length ({declared} bytes) exceeds limit ({max_bytes} bytes).",
            status_code=response.status_code,
        )


async def _ensure_status(
    response: httpx.Response,
    *,
    source: str,
    url: str | None = None,
    allowed_statuses: tuple[int, ...] = (200,),
) -> None:
    if response.status_code not in allowed_statuses:
        await response.aclose()
        target = url if url is not None else str(response.url)
        raise UpstreamError(
            source=source,
            message=f"Upstream returned HTTP {response.status_code} for {target}.",
            status_code=response.status_code,
        )


def _decode_json_bytes(
    raw: bytes,
    *,
    source: str,
    url: str | None = None,
    status_code: int | None = None,
) -> Any:
    try:
        return json.loads(raw.decode("utf-8-sig"), parse_constant=_reject_json_constant)
    except (UnicodeDecodeError, ValueError, RecursionError) as exc:
        where = f" from {url}" if url else ""
        raise UpstreamError(
            source=source,
            message=f"Failed to decode JSON{where}: {exc}",
            status_code=status_code,
        ) from exc


def _resolve_redirect(
    *,
    request: httpx.Request,
    location: str,
    status_code: int,
    source: str,
    original_url: str,
    redirects_followed: int,
    current_method: str,
    current_json: Any,
    current_headers: dict[str, str],
) -> tuple[str, httpx.URL, Any, dict[str, str]]:
    stripped_location = location.strip()
    if not stripped_location:
        raise UpstreamError(
            source=source,
            message=f"Empty redirect Location header from {request.url}.",
            status_code=status_code,
        )
    if redirects_followed > MAX_REDIRECTS:
        raise UpstreamError(
            source=source,
            message=f"Exceeded maximum redirects ({MAX_REDIRECTS}) requesting {original_url}.",
            status_code=status_code,
        )
    try:
        next_url = request.url.join(stripped_location)
    except httpx.InvalidURL as exc:
        raise UpstreamError(
            source=source,
            message=f"Invalid redirect Location {location!r} from {request.url}: {exc}",
            status_code=status_code,
        ) from exc
    _validate_https_url(next_url, source=source, is_redirect=True)

    next_headers = current_headers
    if (next_url.host, next_url.port) != (request.url.host, request.url.port):
        next_headers = _strip_headers_for_cross_origin_redirect(next_headers)

    next_method = current_method
    next_json = current_json
    if status_code == 303 or (status_code in (301, 302) and next_method == "POST"):
        next_method = "GET"
        next_json = None
        next_headers = _strip_body_headers(next_headers)

    return next_method, next_url, next_json, next_headers


class _StreamFileHandle:
    """Thread-safe, cancellation-aware file handle for ``HttpClient.stream_to_file``."""

    def __init__(self, dest_path: Path) -> None:
        self.dest_path = dest_path
        self._lock = threading.Lock()
        self._cancelled = threading.Event()
        self._fh: BinaryIO | None = None
        self._opened = False
        self._closed = False

    def _open_raw(self) -> BinaryIO:
        self.dest_path.parent.mkdir(parents=True, exist_ok=True)
        return self.dest_path.open("wb")

    def mark_cancelled(self) -> None:
        self._cancelled.set()

    def open(self) -> None:
        with self._lock:
            if self._cancelled.is_set() or self._closed:
                return
            fh = self._open_raw()
            self._opened = True
            if self._cancelled.is_set():
                with contextlib.suppress(OSError, ValueError):
                    fh.close()
                with contextlib.suppress(OSError):
                    self.dest_path.unlink(missing_ok=True)
                self._closed = True
                return
            self._fh = fh

    def write(self, data: bytes) -> None:
        with self._lock:
            if self._cancelled.is_set() or self._closed or self._fh is None:
                return
            self._fh.write(data)

    def finish_close(self) -> None:
        with self._lock:
            fh = self._fh
            self._fh = None
            self._closed = True
            if fh is not None:
                fh.close()

    def abort_cleanup(self, *, unlink: bool = True) -> None:
        self._cancelled.set()
        with self._lock:
            fh = self._fh
            self._fh = None
            self._closed = True
            opened = self._opened
            try:
                if fh is not None:
                    with contextlib.suppress(OSError, ValueError):
                        fh.close()
            finally:
                if unlink and opened:
                    with contextlib.suppress(OSError):
                        self.dest_path.unlink(missing_ok=True)


class HttpClient:
    """Lifespan-managed async HTTP client with HTTPS redirect enforcement and bounded TTL caching."""

    def __init__(
        self,
        config: Config,
        client: httpx.AsyncClient | None = None,
        *,
        cache_max_entries: int = 256,
    ) -> None:
        self.config = config
        self.cache = TTLCache(max_entries=cache_max_entries)
        self._owns_client = client is None
        if client is None:
            self._client = httpx.AsyncClient(
                timeout=httpx.Timeout(config.http_timeout),
                headers={"User-Agent": config.user_agent},
            )
        else:
            self._client = client

    async def __aenter__(self) -> HttpClient:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        """Close the underlying httpx.AsyncClient only if owned by this HttpClient."""
        if self._owns_client:
            await self._client.aclose()

    def busone_headers(self) -> dict[str, str]:
        """Return required BusOne identification headers, or raise UpstreamError if BusOne is disabled."""
        if not self.config.enable_busone:
            raise UpstreamError(
                source="busone",
                message="BusOne proxy is disabled (TPL_LOMBARDIA_ENABLE_BUSONE=0).",
                hint=(
                    "Set TPL_LOMBARDIA_ENABLE_BUSONE=1 for personal/non-commercial use, or use official "
                    "alternatives (Muoversi in Lombardia planner, ViaggiaTreno rail, APAM Mantova, "
                    "or official GTFS feeds: atm, trenord, varesine)."
                ),
            )
        return {
            "X-BusOne-Client": BUSONE_CLIENT_HEADER,
            "X-BusOne-Use": BUSONE_USE_HEADER,
        }

    def _build_request(
        self,
        method: str,
        url: httpx.URL,
        *,
        source: str,
        params: Any,
        json_body: Any,
        headers: dict[str, str],
        timeout: httpx.Timeout | float,
    ) -> httpx.Request:
        try:
            return self._client.build_request(
                method,
                url,
                params=params,
                json=json_body,
                headers=headers,
                timeout=timeout,
            )
        except (httpx.InvalidURL, httpx.HTTPError, UnicodeEncodeError) as exc:
            raise UpstreamError(
                source=source,
                message=f"Failed to build HTTP request for {url}: {exc}",
            ) from exc

    async def _send_once(
        self,
        request: httpx.Request,
        *,
        source: str,
        stream: bool,
        timeout_env_var: str,
    ) -> httpx.Response:
        try:
            return await self._client.send(
                request,
                stream=stream,
                follow_redirects=False,
            )
        except UpstreamError:
            raise
        except httpx.TimeoutException as exc:
            raise UpstreamError(
                source=source,
                message=f"Request to {request.url} timed out: {exc}",
                hint=f"Retry or increase {timeout_env_var}.",
            ) from exc
        except httpx.HTTPError as exc:
            raise UpstreamError(
                source=source,
                message=f"HTTP transport error for {request.url}: {exc}",
            ) from exc

    async def _send_with_redirects(
        self,
        method: str,
        url: str,
        *,
        source: str,
        params: Mapping[str, Any] | Sequence[tuple[str, Any]] | None = None,
        json_body: Any = None,
        headers: Mapping[str, str] | None = None,
        request_timeout: httpx.Timeout | float | None = None,
        timeout_env_var: str = "TPL_LOMBARDIA_HTTP_TIMEOUT",
        stream: bool = False,
    ) -> httpx.Response:
        current_method = method.upper()
        try:
            current_url = httpx.URL(url)
        except httpx.InvalidURL as exc:
            raise UpstreamError(
                source=source,
                message=f"Invalid URL {url!r}: {exc}",
            ) from exc
        _validate_https_url(current_url, source=source, is_redirect=False)
        current_params: Any = params
        current_json: Any = json_body
        current_headers = _merge_headers(self.config.user_agent, headers)
        effective_timeout = request_timeout if request_timeout is not None else httpx.Timeout(self.config.http_timeout)

        redirects_followed = 0
        while True:
            request = self._build_request(
                current_method,
                current_url,
                source=source,
                params=current_params,
                json_body=current_json,
                headers=current_headers,
                timeout=effective_timeout,
            )
            response = await self._send_once(
                request,
                source=source,
                stream=stream,
                timeout_env_var=timeout_env_var,
            )

            if not (response.is_redirect and "location" in response.headers):
                try:
                    _validate_https_url(response.url, source=source, is_redirect=redirects_followed > 0)
                except Exception:
                    if stream:
                        await response.aclose()
                    raise
                return response

            location = response.headers["location"]
            status_code = response.status_code
            await response.aclose()

            redirects_followed += 1
            current_method, current_url, current_json, current_headers = _resolve_redirect(
                request=request,
                location=location,
                status_code=status_code,
                source=source,
                original_url=url,
                redirects_followed=redirects_followed,
                current_method=current_method,
                current_json=current_json,
                current_headers=current_headers,
            )
            current_params = None

    async def _read_bounded_bytes(
        self,
        response: httpx.Response,
        *,
        source: str,
        max_bytes: int,
    ) -> bytes:
        try:
            _validate_max_bytes(max_bytes)
            _check_content_length(response, max_bytes, source)
            chunks = bytearray()
            async for chunk in response.aiter_bytes():
                chunks.extend(chunk)
                if len(chunks) > max_bytes:
                    raise UpstreamError(
                        source=source,
                        message=f"Response body exceeded maximum allowed size ({max_bytes} bytes).",
                        status_code=response.status_code,
                    )
            return bytes(chunks)
        except UpstreamError:
            raise
        except httpx.TimeoutException as exc:
            raise UpstreamError(
                source=source,
                message=f"Timed out reading response from {response.url}: {exc}",
                hint="Retry or increase TPL_LOMBARDIA_HTTP_TIMEOUT.",
            ) from exc
        except (httpx.HTTPError, httpx.StreamError) as exc:
            raise UpstreamError(
                source=source,
                message=f"Error reading response from {response.url}: {exc}",
            ) from exc
        finally:
            await response.aclose()

    async def get_json(
        self,
        url: str,
        *,
        source: str,
        params: Mapping[str, Any] | Sequence[tuple[str, Any]] | None = None,
        headers: Mapping[str, str] | None = None,
        cache_ttl: float | None = None,
        max_bytes: int = 10_000_000,
        validator: Callable[[Any], None] | None = None,
    ) -> Any:
        """Perform an HTTPS GET request and decode bounded JSON, with optional validated TTL caching."""
        _validate_max_bytes(max_bytes)
        cache_key: str | None = None
        if _is_valid_cache_ttl(cache_ttl):
            cache_key = _normalize_cache_key("json", url, params, headers)
            cached = self.cache.get(cache_key)
            if isinstance(cached, bytes):
                return _decode_json_bytes(cached, source=source, url=url)

        response = await self._send_with_redirects(
            "GET",
            url,
            source=source,
            params=params,
            headers=headers,
            stream=True,
        )
        await _ensure_status(response, source=source, url=url)

        raw = await self._read_bounded_bytes(response, source=source, max_bytes=max_bytes)
        data = _decode_json_bytes(raw, source=source, url=str(response.url), status_code=response.status_code)
        if validator is not None:
            validator(data)

        if cache_key is not None and cache_ttl is not None and data is not None:
            self.cache.set(cache_key, raw, cache_ttl)
        return data

    async def post_json(
        self,
        url: str,
        *,
        source: str,
        json_body: Any = None,
        headers: Mapping[str, str] | None = None,
        max_bytes: int = 10_000_000,
    ) -> Any:
        """Perform an HTTPS POST request with JSON body and decode bounded JSON response."""
        _validate_max_bytes(max_bytes)
        req_headers = dict(headers or {})
        if not any(k.lower() == "accept" for k in req_headers):
            req_headers["Accept"] = "application/json"

        response = await self._send_with_redirects(
            "POST",
            url,
            source=source,
            json_body=json_body,
            headers=req_headers,
            stream=True,
        )
        await _ensure_status(response, source=source, url=url, allowed_statuses=(200, 201))

        raw = await self._read_bounded_bytes(response, source=source, max_bytes=max_bytes)
        return _decode_json_bytes(raw, source=source, url=str(response.url), status_code=response.status_code)

    async def get_text(
        self,
        url: str,
        *,
        source: str,
        params: Mapping[str, Any] | Sequence[tuple[str, Any]] | None = None,
        headers: Mapping[str, str] | None = None,
        cache_ttl: float | None = None,
        max_bytes: int = 10_000_000,
        validator: Callable[[str], None] | None = None,
    ) -> str:
        """Perform an HTTPS GET request and decode bounded text, with optional validated TTL caching."""
        _validate_max_bytes(max_bytes)
        cache_key: str | None = None
        if _is_valid_cache_ttl(cache_ttl):
            cache_key = _normalize_cache_key("text", url, params, headers)
            cached = self.cache.get(cache_key)
            if isinstance(cached, str):
                return cached

        response = await self._send_with_redirects(
            "GET",
            url,
            source=source,
            params=params,
            headers=headers,
            stream=True,
        )
        await _ensure_status(response, source=source, url=url)

        encoding = response.charset_encoding or "utf-8"
        if encoding.lower().replace("_", "-") in ("utf-8", "utf8"):
            encoding = "utf-8-sig"
        raw = await self._read_bounded_bytes(response, source=source, max_bytes=max_bytes)
        try:
            text = raw.decode(encoding, errors="replace")
        except LookupError:
            text = raw.decode("utf-8-sig", errors="replace")
        if validator is not None:
            validator(text)

        if cache_key is not None and cache_ttl is not None:
            self.cache.set(cache_key, text, cache_ttl)
        return text

    async def stream_to_file(
        self,
        url: str,
        dest_path: Path,
        *,
        source: str,
        headers: Mapping[str, str] | None = None,
        max_bytes: int = 150_000_000,
    ) -> dict[str, Any]:
        """Stream an HTTPS resource to disk with size bounds and HTTP 304 support."""
        _validate_max_bytes(max_bytes)
        download_timeout = httpx.Timeout(
            self.config.gtfs_download_timeout,
            connect=self.config.http_timeout,
        )
        response = await self._send_with_redirects(
            "GET",
            url,
            source=source,
            headers=headers,
            request_timeout=download_timeout,
            timeout_env_var="TPL_LOMBARDIA_GTFS_DOWNLOAD_TIMEOUT",
            stream=True,
        )
        final_url = str(response.url)
        etag = response.headers.get("etag")
        last_modified = response.headers.get("last-modified")

        if response.status_code == 304:
            await response.aclose()
            return {
                "status_code": 304,
                "etag": etag,
                "last_modified": last_modified,
                "bytes_written": 0,
                "final_url": final_url,
            }

        await _ensure_status(response, source=source, url=url)

        bytes_written = 0
        completed = False
        open_started = False
        handle = _StreamFileHandle(dest_path)
        buf = bytearray()
        try:
            _check_content_length(response, max_bytes, source)
            open_started = True
            await asyncio.to_thread(handle.open)
            async for chunk in response.aiter_bytes():
                bytes_written += len(chunk)
                if bytes_written > max_bytes:
                    raise UpstreamError(
                        source=source,
                        message=(f"Download from {final_url} exceeded maximum allowed size ({max_bytes} bytes)."),
                        status_code=response.status_code,
                    )
                buf.extend(chunk)
                if len(buf) >= _STREAM_BUFFER_BYTES:
                    payload = bytes(buf)
                    buf.clear()
                    await asyncio.to_thread(handle.write, payload)
            if buf:
                payload = bytes(buf)
                buf.clear()
                await asyncio.to_thread(handle.write, payload)
            await asyncio.to_thread(handle.finish_close)
            completed = True
        except UpstreamError:
            raise
        except httpx.TimeoutException as exc:
            raise UpstreamError(
                source=source,
                message=f"Timed out streaming download from {final_url}: {exc}",
                hint="Retry or increase TPL_LOMBARDIA_GTFS_DOWNLOAD_TIMEOUT.",
            ) from exc
        except (httpx.HTTPError, httpx.StreamError) as exc:
            raise UpstreamError(
                source=source,
                message=f"HTTP error streaming download from {final_url}: {exc}",
            ) from exc
        finally:
            try:
                if open_started and not completed:
                    handle.mark_cancelled()
                    await asyncio.to_thread(handle.abort_cleanup, unlink=True)
            finally:
                await response.aclose()

        return {
            "status_code": response.status_code,
            "etag": etag,
            "last_modified": last_modified,
            "bytes_written": bytes_written,
            "final_url": final_url,
        }


__all__ = [
    "MAX_REDIRECTS",
    "ROME_TZ",
    "HttpClient",
    "TTLCache",
    "UpstreamError",
    "fold_text",
    "haversine_km",
    "rome_now",
]
