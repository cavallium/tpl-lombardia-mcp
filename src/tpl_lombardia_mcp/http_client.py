"""Shared HTTP client with secure HTTPS-only redirects, bounded TTL cache, and pure utilities."""

from __future__ import annotations

import json
import math
import time
import unicodedata
from collections import OrderedDict
from collections.abc import Mapping, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

import httpx

from .config import BUSONE_CLIENT_HEADER, BUSONE_USE_HEADER, ROME_TZ, Config

MAX_REDIRECTS = 5
_EARTH_RADIUS_KM = 6371.0088


class UpstreamError(Exception):
    """Structured error raised when an upstream transit data source fails or is disabled."""

    def __init__(
        self,
        source: str,
        message: str,
        *,
        status_code: int | None = None,
        hint: str | None = None,
    ) -> None:
        self.source = source
        self.message = message
        self.status_code = status_code
        self.hint = hint
        detail = f"[{source}] {message}"
        if status_code is not None:
            detail = f"[{source}] (HTTP {status_code}) {message}"
        super().__init__(detail)

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "error": self.message,
            "source": self.source,
        }
        if self.status_code is not None:
            payload["status_code"] = self.status_code
        if self.hint is not None:
            payload["hint"] = self.hint
        return payload


class TTLCache:
    """Bounded in-memory TTL cache using monotonic time with expired-first and oldest eviction."""

    def __init__(self, max_entries: int = 256) -> None:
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
        if ttl_seconds <= 0:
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


def rome_now() -> datetime:
    """Return the current timezone-aware datetime in Europe/Rome."""
    return datetime.now(ROME_TZ)


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Calculate the great-circle distance in kilometers between two WGS84 coordinates."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lon2 - lon1)
    a = (
        math.sin(d_phi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda / 2.0) ** 2
    )
    c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))
    return _EARTH_RADIUS_KM * c


def fold_text(s: str) -> str:
    """Accent-fold, lowercase, and collapse whitespace for Italian stop/station matching."""
    decomposed = unicodedata.normalize("NFKD", s)
    without_marks = "".join(ch for ch in decomposed if not unicodedata.combining(ch))
    return " ".join(without_marks.casefold().split())


def _validate_https_url(url: httpx.URL, *, source: str, is_redirect: bool = False) -> None:
    if url.scheme.lower() != "https":
        kind = "redirect target" if is_redirect else "URL"
        raise UpstreamError(
            source=source,
            message=f"Refusing non-HTTPS {kind}: scheme {url.scheme!r} is not allowed.",
            hint="Only HTTPS endpoints and HTTPS redirects are permitted.",
        )


def _normalize_cache_key(
    prefix: str,
    url: str,
    params: Mapping[str, Any] | Sequence[tuple[str, Any]] | None,
    headers: Mapping[str, str] | None,
) -> str:
    if params is None:
        norm_params: list[tuple[str, str]] = []
    elif isinstance(params, Mapping):
        norm_params = sorted((str(k), str(v)) for k, v in params.items())
    else:
        norm_params = [(str(k), str(v)) for k, v in params]
    norm_headers = sorted((k.lower(), v) for k, v in (headers or {}).items())
    return json.dumps([prefix, url, norm_params, norm_headers], separators=(",", ":"))


def _merge_headers(default_ua: str, headers: Mapping[str, str] | None) -> dict[str, str]:
    merged: dict[str, str] = {}
    has_ua = False
    if headers:
        for k, v in headers.items():
            merged[k] = v
            if k.lower() == "user-agent":
                has_ua = True
    if not has_ua:
        merged["User-Agent"] = default_ua
    return merged


def _strip_headers_for_cross_origin_redirect(headers: dict[str, str]) -> dict[str, str]:
    blocked = {"authorization", "cookie", "proxy-authorization"}
    return {k: v for k, v in headers.items() if k.lower() not in blocked}


def _strip_body_headers(headers: dict[str, str]) -> dict[str, str]:
    blocked = {"content-length", "content-type", "transfer-encoding"}
    return {k: v for k, v in headers.items() if k.lower() not in blocked}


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
                follow_redirects=True,
                max_redirects=MAX_REDIRECTS,
                headers={"User-Agent": config.user_agent},
                event_hooks={"request": [self._enforce_https_event_hook]},
            )
        else:
            self._client = client

    async def _enforce_https_event_hook(self, request: httpx.Request) -> None:
        _validate_https_url(request.url, source="http", is_redirect=False)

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

    async def _send_with_redirects(
        self,
        method: str,
        url: str,
        *,
        source: str,
        params: Mapping[str, Any] | Sequence[tuple[str, Any]] | None = None,
        json_body: Any = None,
        headers: Mapping[str, str] | None = None,
        timeout: httpx.Timeout | float | None = None,
        stream: bool = False,
    ) -> httpx.Response:
        current_method = method.upper()
        current_url = httpx.URL(url)
        _validate_https_url(current_url, source=source, is_redirect=False)
        current_params: Any = params
        current_json: Any = json_body
        current_headers = _merge_headers(self.config.user_agent, headers)
        effective_timeout = timeout if timeout is not None else httpx.Timeout(self.config.http_timeout)

        redirects_followed = 0
        while True:
            request = self._client.build_request(
                current_method,
                current_url,
                params=current_params,
                json=current_json,
                headers=current_headers,
                timeout=effective_timeout,
            )
            try:
                response = await self._client.send(
                    request,
                    stream=stream,
                    follow_redirects=False,
                )
            except UpstreamError:
                raise
            except httpx.TimeoutException as exc:
                raise UpstreamError(
                    source=source,
                    message=f"Request to {current_url} timed out: {exc}",
                    hint="Retry or increase TPL_LOMBARDIA_HTTP_TIMEOUT.",
                ) from exc
            except httpx.HTTPError as exc:
                raise UpstreamError(
                    source=source,
                    message=f"HTTP transport error for {current_url}: {exc}",
                ) from exc

            if not (response.is_redirect and "location" in response.headers):
                _validate_https_url(response.url, source=source, is_redirect=redirects_followed > 0)
                return response

            location = response.headers["location"]
            status_code = response.status_code
            await response.aclose()

            redirects_followed += 1
            if redirects_followed > MAX_REDIRECTS:
                raise UpstreamError(
                    source=source,
                    message=f"Exceeded maximum redirects ({MAX_REDIRECTS}) requesting {url}.",
                    status_code=status_code,
                )

            next_url = current_url.join(location)
            _validate_https_url(next_url, source=source, is_redirect=True)

            if (next_url.host, next_url.port) != (current_url.host, current_url.port):
                current_headers = _strip_headers_for_cross_origin_redirect(current_headers)

            if status_code == 303 or (status_code in (301, 302) and current_method == "POST"):
                current_method = "GET"
                current_json = None
                current_headers = _strip_body_headers(current_headers)

            current_url = next_url
            current_params = None

    async def _read_bounded_bytes(
        self,
        response: httpx.Response,
        *,
        source: str,
        max_bytes: int,
    ) -> bytes:
        try:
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
        except httpx.HTTPError as exc:
            raise UpstreamError(
                source=source,
                message=f"Error reading response from {response.url}: {exc}",
            ) from exc
        finally:
            await response.aclose()

    def _raise_for_status(self, response: httpx.Response, *, source: str, url: str) -> None:
        if response.status_code < 200 or response.status_code >= 300:
            raise UpstreamError(
                source=source,
                message=f"Upstream returned HTTP {response.status_code} for {url}.",
                status_code=response.status_code,
            )

    async def get_json(
        self,
        url: str,
        *,
        source: str,
        params: Mapping[str, Any] | Sequence[tuple[str, Any]] | None = None,
        headers: Mapping[str, str] | None = None,
        cache_ttl: float | None = None,
        max_bytes: int = 10_000_000,
    ) -> Any:
        """Perform an HTTPS GET request and decode bounded JSON, with optional TTL caching."""
        cache_key: str | None = None
        if cache_ttl is not None and cache_ttl > 0:
            cache_key = _normalize_cache_key("get_json", url, params, headers)
            cached = self.cache.get(cache_key)
            if cached is not None:
                return cached

        response = await self._send_with_redirects(
            "GET",
            url,
            source=source,
            params=params,
            headers=headers,
            stream=True,
        )
        if response.status_code < 200 or response.status_code >= 300:
            await response.aclose()
            self._raise_for_status(response, source=source, url=url)

        raw = await self._read_bounded_bytes(response, source=source, max_bytes=max_bytes)
        try:
            data = json.loads(raw.decode("utf-8-sig"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise UpstreamError(
                source=source,
                message=f"Failed to decode JSON from {response.url}: {exc}",
                status_code=response.status_code,
            ) from exc

        if cache_key is not None and cache_ttl is not None and data is not None:
            self.cache.set(cache_key, data, cache_ttl)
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
        if response.status_code < 200 or response.status_code >= 300:
            await response.aclose()
            self._raise_for_status(response, source=source, url=url)

        raw = await self._read_bounded_bytes(response, source=source, max_bytes=max_bytes)
        try:
            return json.loads(raw.decode("utf-8-sig"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise UpstreamError(
                source=source,
                message=f"Failed to decode JSON from {response.url}: {exc}",
                status_code=response.status_code,
            ) from exc

    async def get_text(
        self,
        url: str,
        *,
        source: str,
        params: Mapping[str, Any] | Sequence[tuple[str, Any]] | None = None,
        headers: Mapping[str, str] | None = None,
        cache_ttl: float | None = None,
        max_bytes: int = 10_000_000,
    ) -> str:
        """Perform an HTTPS GET request and decode bounded text, with optional TTL caching."""
        cache_key: str | None = None
        if cache_ttl is not None and cache_ttl > 0:
            cache_key = _normalize_cache_key("get_text", url, params, headers)
            cached = self.cache.get(cache_key)
            if cached is not None:
                return cached

        response = await self._send_with_redirects(
            "GET",
            url,
            source=source,
            params=params,
            headers=headers,
            stream=True,
        )
        if response.status_code < 200 or response.status_code >= 300:
            await response.aclose()
            self._raise_for_status(response, source=source, url=url)

        encoding = response.charset_encoding or "utf-8"
        raw = await self._read_bounded_bytes(response, source=source, max_bytes=max_bytes)
        try:
            text = raw.decode(encoding, errors="replace")
        except LookupError:
            text = raw.decode("utf-8", errors="replace")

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
        timeout = httpx.Timeout(
            self.config.gtfs_download_timeout,
            connect=self.config.http_timeout,
        )
        response = await self._send_with_redirects(
            "GET",
            url,
            source=source,
            headers=headers,
            timeout=timeout,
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

        if response.status_code < 200 or response.status_code >= 300:
            await response.aclose()
            self._raise_for_status(response, source=source, url=url)

        bytes_written = 0
        wrote_file = False
        try:
            _check_content_length(response, max_bytes, source)
            dest_path.parent.mkdir(parents=True, exist_ok=True)
            with dest_path.open("wb") as fh:
                wrote_file = True
                async for chunk in response.aiter_bytes():
                    bytes_written += len(chunk)
                    if bytes_written > max_bytes:
                        raise UpstreamError(
                            source=source,
                            message=(
                                f"Download from {final_url} exceeded maximum allowed size "
                                f"({max_bytes} bytes)."
                            ),
                            status_code=response.status_code,
                        )
                    fh.write(chunk)
        except UpstreamError:
            if wrote_file and dest_path.exists():
                dest_path.unlink(missing_ok=True)
            raise
        except httpx.TimeoutException as exc:
            if wrote_file and dest_path.exists():
                dest_path.unlink(missing_ok=True)
            raise UpstreamError(
                source=source,
                message=f"Timed out streaming download from {final_url}: {exc}",
                hint="Retry the download later.",
            ) from exc
        except httpx.HTTPError as exc:
            if wrote_file and dest_path.exists():
                dest_path.unlink(missing_ok=True)
            raise UpstreamError(
                source=source,
                message=f"HTTP error streaming download from {final_url}: {exc}",
            ) from exc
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
    "HttpClient",
    "MAX_REDIRECTS",
    "TTLCache",
    "UpstreamError",
    "fold_text",
    "haversine_km",
    "rome_now",
]
