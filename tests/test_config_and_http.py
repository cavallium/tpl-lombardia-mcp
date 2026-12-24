"""Unit tests for config.py and http_client.py (zero network calls)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import httpx
import pytest

from tpl_lombardia_mcp.config import (
    BUSONE_CLIENT_HEADER,
    BUSONE_RT_FEEDS,
    BUSONE_USE_HEADER,
    GTFS_FEEDS,
    OPERATOR_COVERAGE,
    ROME_TZ,
    Config,
)
from tpl_lombardia_mcp.http_client import (
    MAX_REDIRECTS,
    HttpClient,
    TTLCache,
    UpstreamError,
    fold_text,
    haversine_km,
    rome_now,
)


def _make_config(tmp_path: Path, *, enable_busone: bool = True) -> Config:
    return Config(
        cache_dir=tmp_path / "cache",
        enable_busone=enable_busone,
        gtfs_ttl_hours=24.0,
        http_timeout=5.0,
        gtfs_download_timeout=10.0,
    )


class TestConfigAndCatalogs:
    def test_from_env_defaults(self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
        for var in (
            "TPL_LOMBARDIA_CACHE_DIR",
            "TPL_LOMBARDIA_ENABLE_BUSONE",
            "TPL_LOMBARDIA_GTFS_TTL_HOURS",
            "TPL_LOMBARDIA_HTTP_TIMEOUT",
            "TPL_LOMBARDIA_GTFS_DOWNLOAD_TIMEOUT",
            "XDG_CACHE_HOME",
        ):
            monkeypatch.delenv(var, raising=False)
        monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "xdg"))

        cfg = Config.from_env()
        assert cfg.cache_dir == tmp_path / "xdg" / "tpl-lombardia-mcp"
        assert cfg.enable_busone is True
        assert cfg.gtfs_ttl_hours == 24.0
        assert cfg.http_timeout == 20.0
        assert cfg.gtfs_download_timeout == 120.0

    @pytest.mark.parametrize("raw_val", ["0", "false", "FALSE", "no", "off"])
    def test_from_env_disable_busone(self, monkeypatch: pytest.MonkeyPatch, raw_val: str) -> None:
        monkeypatch.setenv("TPL_LOMBARDIA_ENABLE_BUSONE", raw_val)
        cfg = Config.from_env()
        assert cfg.enable_busone is False

    def test_from_env_custom_cache_dir_and_timeouts(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        custom_dir = tmp_path / "custom-gtfs-cache"
        monkeypatch.setenv("TPL_LOMBARDIA_CACHE_DIR", str(custom_dir))
        monkeypatch.setenv("TPL_LOMBARDIA_ENABLE_BUSONE", "1")
        monkeypatch.setenv("TPL_LOMBARDIA_GTFS_TTL_HOURS", "12.5")
        monkeypatch.setenv("TPL_LOMBARDIA_HTTP_TIMEOUT", "15")
        monkeypatch.setenv("TPL_LOMBARDIA_GTFS_DOWNLOAD_TIMEOUT", "90")

        cfg = Config.from_env()
        assert cfg.cache_dir == custom_dir
        assert cfg.enable_busone is True
        assert cfg.gtfs_ttl_hours == 12.5
        assert cfg.http_timeout == 15.0
        assert cfg.gtfs_download_timeout == 90.0

    def test_from_env_invalid_values(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("TPL_LOMBARDIA_ENABLE_BUSONE", "maybe")
        with pytest.raises(ValueError, match="TPL_LOMBARDIA_ENABLE_BUSONE"):
            Config.from_env()

        monkeypatch.setenv("TPL_LOMBARDIA_ENABLE_BUSONE", "1")
        monkeypatch.setenv("TPL_LOMBARDIA_HTTP_TIMEOUT", "-5")
        with pytest.raises(ValueError, match="TPL_LOMBARDIA_HTTP_TIMEOUT"):
            Config.from_env()

    @pytest.mark.parametrize("bad_float", ["nan", "NaN", "inf", "-inf", "Infinity", "-Infinity"])
    @pytest.mark.parametrize(
        "env_var",
        [
            "TPL_LOMBARDIA_GTFS_TTL_HOURS",
            "TPL_LOMBARDIA_HTTP_TIMEOUT",
            "TPL_LOMBARDIA_GTFS_DOWNLOAD_TIMEOUT",
        ],
    )
    def test_from_env_rejects_non_finite_floats(
        self, monkeypatch: pytest.MonkeyPatch, env_var: str, bad_float: str
    ) -> None:
        monkeypatch.delenv("TPL_LOMBARDIA_ENABLE_BUSONE", raising=False)
        monkeypatch.delenv("TPL_LOMBARDIA_GTFS_TTL_HOURS", raising=False)
        monkeypatch.delenv("TPL_LOMBARDIA_HTTP_TIMEOUT", raising=False)
        monkeypatch.delenv("TPL_LOMBARDIA_GTFS_DOWNLOAD_TIMEOUT", raising=False)
        monkeypatch.setenv(env_var, bad_float)
        with pytest.raises(ValueError, match=f"{env_var}.*finite"):
            Config.from_env()

    def test_gtfs_feeds_catalog_and_licensing(self) -> None:
        expected_ids = {
            "atm",
            "trenord",
            "varesine",
            "arriva",
            "italo",
            "brescia",
            "autoguidovie",
            "starmobility",
            "asf",
            "trenitalia",
        }
        assert len(GTFS_FEEDS) == 10
        assert set(GTFS_FEEDS.keys()) == expected_ids

        official = {k for k, v in GTFS_FEEDS.items() if not v.requires_busone}
        assert official == {"atm", "trenord", "varesine"}

        commercial = {k for k, v in GTFS_FEEDS.items() if v.commercial_allowed}
        non_commercial = {k for k, v in GTFS_FEEDS.items() if not v.commercial_allowed}
        assert commercial == {"atm", "trenord", "varesine", "arriva", "italo"}
        assert non_commercial == {"brescia", "autoguidovie", "starmobility", "asf", "trenitalia"}

        atm_dict = GTFS_FEEDS["atm"].to_dict()
        assert atm_dict["feed_id"] == "atm"
        assert atm_dict["commercial_allowed"] is True
        assert isinstance(atm_dict["operators"], list)

    def test_busone_rt_feeds_catalog(self) -> None:
        expected_slugs = {"arriva", "brescia", "autoguidovie", "starmobility", "asf"}
        assert len(BUSONE_RT_FEEDS) == 5
        assert set(BUSONE_RT_FEEDS.keys()) == expected_slugs
        assert BUSONE_RT_FEEDS["arriva"].commercial_allowed is True
        for slug in ("brescia", "autoguidovie", "starmobility", "asf"):
            spec = BUSONE_RT_FEEDS[slug]
            assert spec.commercial_allowed is False
            assert spec.trip_updates_url.endswith("/gtfs-rt/trip-updates.json")
            assert spec.vehicle_positions_url.endswith("/gtfs-rt/vehicle-positions.json")
            assert "BusOne" in spec.attribution
            assert spec.to_dict()["slug"] == slug

    def test_operator_coverage_non_empty(self) -> None:
        assert len(OPERATOR_COVERAGE) >= 10
        required_keys = {
            "bacino",
            "operator",
            "intermodal_planner",
            "static_gtfs",
            "realtime",
            "alerts",
            "gaps_and_reasons",
        }
        for row in OPERATOR_COVERAGE:
            assert required_keys.issubset(row.keys())


class TestTTLCache:
    def test_set_get_and_expiry(self, monkeypatch: pytest.MonkeyPatch) -> None:
        now = [1000.0]
        monkeypatch.setattr("tpl_lombardia_mcp.http_client.time.monotonic", lambda: now[0])

        cache = TTLCache(max_entries=4)
        cache.set("k1", {"ok": True}, ttl_seconds=10.0)
        assert cache.get("k1") == {"ok": True}
        assert len(cache) == 1

        now[0] = 1009.9
        assert cache.get("k1") == {"ok": True}

        now[0] = 1010.0
        assert cache.get("k1") is None
        assert len(cache) == 0

    def test_max_entries_eviction_expired_first_then_oldest(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        now = [100.0]
        monkeypatch.setattr("tpl_lombardia_mcp.http_client.time.monotonic", lambda: now[0])

        cache = TTLCache(max_entries=2)
        cache.set("short", "v1", ttl_seconds=5.0)
        cache.set("long", "v2", ttl_seconds=50.0)
        assert len(cache) == 2

        # Expire 'short', insert 'third' -> 'short' is purged, 'long' remains
        now[0] = 106.0
        cache.set("third", "v3", ttl_seconds=50.0)
        assert cache.get("short") is None
        assert cache.get("long") == "v2"
        assert cache.get("third") == "v3"

        # Now both 'long' and 'third' are live; inserting 'fourth' evicts oldest ('long')
        cache.set("fourth", "v4", ttl_seconds=50.0)
        assert len(cache) == 2
        assert cache.get("long") is None
        assert cache.get("third") == "v3"
        assert cache.get("fourth") == "v4"

        cache.clear()
        assert len(cache) == 0

    def test_invalid_max_entries_and_non_positive_ttl(self) -> None:
        with pytest.raises(ValueError):
            TTLCache(max_entries=0)
        cache = TTLCache(max_entries=2)
        cache.set("a", 1, ttl_seconds=10.0)
        cache.set("a", 2, ttl_seconds=0.0)
        assert cache.get("a") is None


class TestPureHelpers:
    def test_haversine_km(self) -> None:
        assert haversine_km(45.4642, 9.1900, 45.4642, 9.1900) == pytest.approx(0.0, abs=1e-9)
        # Milano Duomo to Bergamo center (~45.5 km)
        dist = haversine_km(45.4642, 9.1900, 45.6983, 9.6773)
        assert 43.0 < dist < 48.0

    def test_fold_text(self) -> None:
        assert fold_text("  Città   Studi È  ") == "citta studi e"
        assert fold_text("Milano Porta Garibaldi (Passante)") == "milano porta garibaldi (passante)"
        assert fold_text("ÀÈÌÒÙàèìòù") == "aeiouaeiou"

    def test_rome_now(self) -> None:
        dt = rome_now()
        assert dt.tzinfo == ROME_TZ


class TestHttpClient:
    async def test_busone_headers_enabled_and_disabled(self, tmp_path: Path) -> None:
        enabled_http = HttpClient(_make_config(tmp_path, enable_busone=True))
        headers = enabled_http.busone_headers()
        assert headers["X-BusOne-Client"] == BUSONE_CLIENT_HEADER
        assert headers["X-BusOne-Use"] == BUSONE_USE_HEADER
        await enabled_http.aclose()

        disabled_http = HttpClient(_make_config(tmp_path, enable_busone=False))
        with pytest.raises(UpstreamError) as exc_info:
            disabled_http.busone_headers()
        assert exc_info.value.source == "busone"
        assert exc_info.value.hint is not None
        assert "TPL_LOMBARDIA_ENABLE_BUSONE" in exc_info.value.message
        await disabled_http.aclose()

    async def test_redirect_https_ok(self, tmp_path: Path) -> None:
        seen_urls: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen_urls.append(str(request.url))
            if str(request.url) == "https://example.it/start":
                return httpx.Response(302, headers={"Location": "https://cdn.example.it/final.json"})
            if str(request.url) == "https://cdn.example.it/final.json":
                return httpx.Response(200, json={"status": "ok"})
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(_make_config(tmp_path), client=raw)
            data = await http.get_json("https://example.it/start", source="test")
            assert data == {"status": "ok"}
            assert seen_urls == [
                "https://example.it/start",
                "https://cdn.example.it/final.json",
            ]

    async def test_redirect_to_http_rejected(self, tmp_path: Path) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(302, headers={"Location": "http://insecure.example.it/data"})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(_make_config(tmp_path), client=raw)
            with pytest.raises(UpstreamError) as exc_info:
                await http.get_json("https://example.it/start", source="test")
            assert "non-HTTPS" in exc_info.value.message

    async def test_direct_http_url_rejected(self, tmp_path: Path) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(_make_config(tmp_path), client=raw)
            with pytest.raises(UpstreamError, match="non-HTTPS"):
                await http.get_text("http://example.it/plain", source="test")

    async def test_too_many_redirects_rejected(self, tmp_path: Path) -> None:
        hop = [0]

        def handler(request: httpx.Request) -> httpx.Response:
            hop[0] += 1
            return httpx.Response(302, headers={"Location": f"https://example.it/hop/{hop[0]}"})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(_make_config(tmp_path), client=raw)
            with pytest.raises(UpstreamError, match=f"maximum redirects \\({MAX_REDIRECTS}\\)"):
                await http.get_json("https://example.it/hop/0", source="test")
            assert hop[0] == MAX_REDIRECTS + 1

    async def test_max_bytes_rejected_by_content_length_and_body(self, tmp_path: Path) -> None:
        class _ChunkStream(httpx.AsyncByteStream):
            def __init__(self, chunks: list[bytes]) -> None:
                self._chunks = chunks

            async def __aiter__(self):
                for chunk in self._chunks:
                    yield chunk

        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/declared":
                return httpx.Response(
                    200,
                    content=b"0123456789",
                    headers={"Content-Length": "9999"},
                )
            # No Content-Length header -> exercises streaming byte-counter cap
            return httpx.Response(200, stream=_ChunkStream([b"x" * 60, b"y" * 60]))

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(_make_config(tmp_path), client=raw)
            with pytest.raises(UpstreamError, match="Content-Length"):
                await http.get_text("https://example.it/declared", source="test", max_bytes=100)
            with pytest.raises(UpstreamError, match="exceeded maximum allowed size"):
                await http.get_text("https://example.it/stream", source="test", max_bytes=100)

    async def test_cross_origin_redirect_strips_sensitive_headers(self, tmp_path: Path) -> None:
        seen_headers: list[dict[str, str]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen_headers.append(dict(request.headers))
            if request.url.host == "a.example.it":
                return httpx.Response(302, headers={"Location": "https://b.example.it/data"})
            return httpx.Response(200, json={"ok": True})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(_make_config(tmp_path), client=raw)
            res = await http.get_json(
                "https://a.example.it/start",
                source="test",
                headers={"Authorization": "Bearer secret", "X-Custom": "keep"},
            )
            assert res == {"ok": True}
            assert "authorization" in seen_headers[0]
            assert "authorization" not in seen_headers[1]
            assert seen_headers[1]["x-custom"] == "keep"

    async def test_get_json_invalid_json_and_http_error(self, tmp_path: Path) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/bad-json":
                return httpx.Response(200, content=b"{not json")
            return httpx.Response(502)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(_make_config(tmp_path), client=raw)
            with pytest.raises(UpstreamError, match="Failed to decode JSON"):
                await http.get_json("https://example.it/bad-json", source="test")
            with pytest.raises(UpstreamError) as exc_info:
                await http.get_json("https://example.it/down", source="test")
            assert exc_info.value.status_code == 502

    async def test_get_json_caching_and_post_json(self, tmp_path: Path) -> None:
        calls = {"get": 0, "post": 0}
        captured_post: dict[str, Any] = {}

        def handler(request: httpx.Request) -> httpx.Response:
            if request.method == "GET":
                calls["get"] += 1
                return httpx.Response(200, json={"count": calls["get"]})
            calls["post"] += 1
            captured_post["body"] = request.content.decode("utf-8")
            return httpx.Response(200, json={"posted": True})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(_make_config(tmp_path), client=raw)
            r1 = await http.get_json("https://example.it/data", source="test", cache_ttl=60.0)
            r2 = await http.get_json("https://example.it/data", source="test", cache_ttl=60.0)
            assert r1 == {"count": 1}
            assert r2 == {"count": 1}
            assert calls["get"] == 1

            p = await http.post_json(
                "https://example.it/submit", source="test", json_body={"hello": "world"}
            )
            assert p == {"posted": True}
            assert '"hello"' in captured_post["body"]

    async def test_stream_to_file_ok_304_and_max_bytes_cleanup(self, tmp_path: Path) -> None:
        class _ChunkStream(httpx.AsyncByteStream):
            def __init__(self, chunks: list[bytes]) -> None:
                self._chunks = chunks

            async def __aiter__(self):
                for chunk in self._chunks:
                    yield chunk

        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/feed.zip":
                if request.headers.get("if-none-match") == '"v1"':
                    return httpx.Response(304, headers={"ETag": '"v1"'})
                return httpx.Response(
                    200,
                    content=b"PK\x03\x04dummy-zip-bytes",
                    headers={"ETag": '"v1"', "Last-Modified": "Thu, 24 Dec 2026 10:00:00 GMT"},
                )
            if request.url.path == "/huge.zip":
                return httpx.Response(200, stream=_ChunkStream([b"A" * 60, b"B" * 60]))
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(_make_config(tmp_path), client=raw)

            dest = tmp_path / "dl" / "feed.zip"
            meta = await http.stream_to_file("https://example.it/feed.zip", dest, source="gtfs")
            assert meta["status_code"] == 200
            assert meta["etag"] == '"v1"'
            assert meta["bytes_written"] == len(b"PK\x03\x04dummy-zip-bytes")
            assert dest.read_bytes() == b"PK\x03\x04dummy-zip-bytes"

            dest_304 = tmp_path / "dl" / "feed_304.zip"
            meta_304 = await http.stream_to_file(
                "https://example.it/feed.zip",
                dest_304,
                source="gtfs",
                headers={"If-None-Match": '"v1"'},
            )
            assert meta_304["status_code"] == 304
            assert meta_304["bytes_written"] == 0
            assert not dest_304.exists()

            dest_huge = tmp_path / "dl" / "huge.zip"
            with pytest.raises(UpstreamError, match="exceeded maximum allowed size"):
                await http.stream_to_file(
                    "https://example.it/huge.zip",
                    dest_huge,
                    source="gtfs",
                    max_bytes=100,
                )
            assert not dest_huge.exists()
