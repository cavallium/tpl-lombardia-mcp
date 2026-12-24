"""Unit tests for _utils.py, config.py, and http_client.py (zero network calls)."""

from __future__ import annotations

import asyncio
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest

from tpl_lombardia_mcp._utils import (
    clamp_limit,
    clean_str,
    format_error_dict,
    get_str_field,
    parse_date_rome,
    parse_rome_datetime,
    parse_time_hms,
    strip_html,
    to_bool,
    to_float,
    to_int,
    validate_coords,
    validate_radius_km,
)
from tpl_lombardia_mcp.config import (
    BUSONE_CLIENT_HEADER,
    BUSONE_RT_FEEDS,
    BUSONE_USE_HEADER,
    GTFS_FEEDS,
    OPERATOR_COVERAGE,
    ROME_TZ,
    Config,
    get_operator_coverage,
)
from tpl_lombardia_mcp.http_client import (
    MAX_REDIRECTS,
    HttpClient,
    TTLCache,
    UpstreamError,
    _close_and_maybe_unlink,
    _merge_headers,
    _open_dest_file,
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


class TestUtils:
    def test_clean_str(self) -> None:
        assert clean_str("  Milano  ") == "Milano"
        assert clean_str("") is None
        assert clean_str("   \t\n ") is None
        assert clean_str(0) == "0"
        assert clean_str(42) == "42"
        assert clean_str(0.0) == "0.0"
        assert clean_str(3.14) == "3.14"
        assert clean_str(float("nan")) is None
        assert clean_str(float("inf")) is None
        assert clean_str(float("-inf")) is None
        assert clean_str(True) is None
        assert clean_str(False) is None
        assert clean_str(None) is None
        assert clean_str(["a"]) is None
        assert clean_str({"a": 1}) is None

    def test_get_str_field(self) -> None:
        data: dict[str, Any] = {
            "empty": "",
            "spaces": "   ",
            "flag": True,
            "none": None,
            "code": 123,
            "name": "  Lambrate  ",
        }
        assert get_str_field(data, "empty", "spaces", "flag", "none", "name") == "Lambrate"
        assert get_str_field(data, "missing", "code", "name") == "123"
        assert get_str_field(data, "empty", "spaces", "missing") is None

    def test_to_int(self) -> None:
        assert to_int(0) == 0
        assert to_int(42) == 42
        assert to_int(-7) == -7
        assert to_int(3.0) == 3
        assert to_int(3.9) == 3
        assert to_int("  128 ") == 128
        assert to_int("1798118100000.0") == 1798118100000
        assert to_int("0.0") == 0
        assert to_int(True) is None
        assert to_int(False) is None
        assert to_int(None) is None
        assert to_int("") is None
        assert to_int("   ") is None
        assert to_int("abc") is None
        assert to_int(float("nan")) is None
        assert to_int(float("inf")) is None
        assert to_int("nan") is None
        assert to_int("inf") is None
        assert to_int("1e309") is None
        assert to_int([1]) is None

    def test_to_float(self) -> None:
        assert to_float(0.0) == 0.0
        assert to_float(0) == 0.0
        assert to_float(" 45.4642 ") == pytest.approx(45.4642)
        assert to_float(True) is None
        assert to_float(False) is None
        assert to_float(None) is None
        assert to_float("") is None
        assert to_float("abc") is None
        assert to_float(float("nan")) is None
        assert to_float(float("inf")) is None
        assert to_float("Infinity") is None
        assert to_float([1.5]) is None
        assert to_float([0.0], unwrap_list=True) == 0.0
        assert to_float(("9.19",), unwrap_list=True) == pytest.approx(9.19)
        assert to_float([True], unwrap_list=True) is None
        assert to_float([], unwrap_list=True) is None
        assert to_float([1.0, 2.0], unwrap_list=True) is None

    def test_to_bool(self) -> None:
        assert to_bool(True) is True
        assert to_bool(False) is False
        assert to_bool(1) is True
        assert to_bool(0) is False
        assert to_bool(2.5) is True
        assert to_bool(0.0) is False
        assert to_bool(float("nan"), default=False) is False
        assert to_bool(float("inf"), default=True) is True
        for raw in ("1", "true", "TRUE", "yes", " on "):
            assert to_bool(raw) is True
        for raw in ("0", "false", "FALSE", "no", "off", "", "   "):
            assert to_bool(raw, default=True) is False
        assert to_bool("unknown", default=True) is True
        assert to_bool(None, default=True) is True
        assert to_bool(None, default=False) is False

    def test_clamp_limit(self) -> None:
        assert clamp_limit(10) == 10
        assert clamp_limit("15") == 15  # type: ignore[arg-type]
        assert clamp_limit(0) == 1
        assert clamp_limit(-5) == 1
        assert clamp_limit(500, max_limit=100) == 100
        assert clamp_limit(None, default=25, max_limit=100) == 25
        assert clamp_limit(None, default=200, max_limit=50) == 50
        with pytest.raises(ValueError, match="boolean"):
            clamp_limit(True)
        with pytest.raises(ValueError, match="boolean"):
            clamp_limit(False)
        for bad_limit in (1.9, 2.0, float("nan"), "1.9", "abc", "\u0661\u0660", [5]):
            with pytest.raises(ValueError, match="Invalid limit"):
                clamp_limit(bad_limit)  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="max_limit"):
            clamp_limit(10, max_limit=0)
        with pytest.raises(ValueError, match="max_limit"):
            clamp_limit(10, max_limit=True)

    def test_validate_coords(self) -> None:
        assert validate_coords(None, None) is None
        assert validate_coords(45.4642, 9.19) == (45.4642, 9.19)
        assert validate_coords(0, 0) == (0.0, 0.0)
        assert validate_coords(-90.0, -180.0) == (-90.0, -180.0)
        assert validate_coords(90.0, 180.0) == (90.0, 180.0)

        with pytest.raises(ValueError, match="Both lat and lon are required"):
            validate_coords(None, None, required=True)
        with pytest.raises(ValueError, match="provided together"):
            validate_coords(45.0, None)
        with pytest.raises(ValueError, match="provided together"):
            validate_coords(None, 9.0)
        with pytest.raises(ValueError, match="booleans"):
            validate_coords(True, 9.0)
        with pytest.raises(ValueError, match="booleans"):
            validate_coords(45.0, False)
        with pytest.raises(ValueError, match="finite"):
            validate_coords(float("nan"), 9.0)
        with pytest.raises(ValueError, match="finite"):
            validate_coords(45.0, float("inf"))
        with pytest.raises(ValueError, match="lat must be between -90 and 90"):
            validate_coords(90.1, 9.0)
        with pytest.raises(ValueError, match="lat must be between -90 and 90"):
            validate_coords(-90.1, 9.0)
        with pytest.raises(ValueError, match="lon must be between -180 and 180"):
            validate_coords(45.0, 180.1)
        with pytest.raises(ValueError, match="lon must be between -180 and 180"):
            validate_coords(45.0, -180.1)

    def test_validate_radius_km(self) -> None:
        assert validate_radius_km(None) is None
        assert validate_radius_km(5) == 5.0
        assert validate_radius_km(0.0, allow_zero=True) == 0.0
        assert validate_radius_km(500.0) == 500.0

        with pytest.raises(ValueError, match="boolean"):
            validate_radius_km(True)
        with pytest.raises(ValueError, match="finite"):
            validate_radius_km(float("nan"))
        with pytest.raises(ValueError, match="finite"):
            validate_radius_km(float("inf"))
        with pytest.raises(ValueError, match="> 0"):
            validate_radius_km(0.0)
        with pytest.raises(ValueError, match=">= 0"):
            validate_radius_km(-1.0, allow_zero=True)
        with pytest.raises(ValueError, match=r"<= 500\.0"):
            validate_radius_km(500.1)

    def test_parse_date_rome(self) -> None:
        assert parse_date_rome(None) is None
        assert parse_date_rome("   ") is None
        assert parse_date_rome("2026-12-24") == date(2026, 12, 24)
        assert parse_date_rome("24/12/2026") == date(2026, 12, 24)
        assert parse_date_rome("20261224", accept_compact_ymd=True) == date(2026, 12, 24)
        assert parse_date_rome("1900-01-01") == date(1900, 1, 1)
        assert parse_date_rome("9998-12-31") == date(9998, 12, 31)

        with pytest.raises(ValueError, match="Invalid date format"):
            parse_date_rome("20261224", accept_compact_ymd=False)
        with pytest.raises(ValueError, match="Invalid calendar date"):
            parse_date_rome("2026-02-29")
        with pytest.raises(ValueError, match="Invalid calendar date"):
            parse_date_rome("31/04/2026")
        with pytest.raises(ValueError, match="Invalid date format"):
            parse_date_rome("2026/12/24")
        # Out-of-range years rejected to prevent OverflowError on d_prev/d_next/LMT offsets
        for out_of_range in ("0001-01-01", "1899-12-31", "9999-12-31", "31/12/9999"):
            with pytest.raises(ValueError, match="1900 and 9998"):
                parse_date_rome(out_of_range)
        # Non-ASCII digits rejected (re.ASCII)
        for non_ascii_date in ("٢٠٢٦-١٢-٢٤", "٢٤/١٢/٢٠٢٦"):
            with pytest.raises(ValueError, match="Invalid date format"):
                parse_date_rome(non_ascii_date)
        with pytest.raises(ValueError, match="Invalid date format"):
            parse_date_rome("٢٠٢٦١٢٢٤", accept_compact_ymd=True)

    def test_parse_time_hms(self) -> None:
        assert parse_time_hms(None) is None
        assert parse_time_hms("") is None
        assert parse_time_hms("9:05") == (9, 5, 0)
        assert parse_time_hms("09:05") == (9, 5, 0)
        assert parse_time_hms("9:05:30") == (9, 5, 30)
        assert parse_time_hms("23:59:59") == (23, 59, 59)
        assert parse_time_hms("24:00", allow_2400=True) == (24, 0, 0)
        assert parse_time_hms("24:00:00", allow_2400=True) == (24, 0, 0)

        with pytest.raises(ValueError, match="Invalid time value"):
            parse_time_hms("24:00", allow_2400=False)
        with pytest.raises(ValueError, match="Invalid time value"):
            parse_time_hms("24:01", allow_2400=True)
        with pytest.raises(ValueError, match="Invalid time value"):
            parse_time_hms("12:60")
        with pytest.raises(ValueError, match="Invalid time format"):
            parse_time_hms("noon")
        # Non-ASCII digits rejected (re.ASCII)
        with pytest.raises(ValueError, match="Invalid time format"):
            parse_time_hms("٠٩:٣٠")

    def test_parse_rome_datetime(self) -> None:
        fixed = datetime(2026, 12, 24, 14, 30, 15, tzinfo=ROME_TZ)
        assert parse_rome_datetime(None, None, now=fixed) == fixed
        assert parse_rome_datetime("2026-12-25", None, now=fixed) == datetime(2026, 12, 25, 14, 30, 15, tzinfo=ROME_TZ)
        assert parse_rome_datetime(None, "08:15", now=fixed) == datetime(2026, 12, 24, 8, 15, 0, tzinfo=ROME_TZ)
        assert parse_rome_datetime("20261231", "19:45:10", now=fixed, accept_compact_ymd=True) == datetime(
            2026, 12, 31, 19, 45, 10, tzinfo=ROME_TZ
        )
        utc_now = datetime(2026, 12, 24, 13, 30, 0, tzinfo=UTC)
        assert parse_rome_datetime(None, None, now=utc_now) == datetime(2026, 12, 24, 14, 30, 0, tzinfo=ROME_TZ)

    def test_strip_html(self) -> None:
        assert strip_html(None) == ""
        assert strip_html("") == ""
        # Single unescape only: must NOT double-unescape &amp;lt;b&amp;gt; into <b>
        assert strip_html("<p>Literal &amp;lt;b&amp;gt; and A &amp; B</p>") == "Literal &lt;b&gt; and A & B"
        # Block & table tags must separate adjacent text cleanly
        assert strip_html("<h1>Avviso</h1><table><tr><td>Linea 1</td><td>Deviata</td></tr></table>") == (
            "Avviso Linea 1 Deviata"
        )
        assert strip_html("<div>Riga 1<br/>Riga 2</div>") == "Riga 1 Riga 2"
        # Skips script and style contents
        assert strip_html("<style>.x { color: red; }</style><script>alert('x')</script><p>Visibile</p>") == "Visibile"
        # Self-closing script does not swallow subsequent text
        assert strip_html('<script src="a.js"/><p>OK</p>') == "OK"

    def test_format_error_dict(self) -> None:
        err = UpstreamError("rail", "Blocked", status_code=403, hint="Use fallback")
        assert format_error_dict(err) == {
            "error": "Blocked",
            "source": "rail",
            "status_code": 403,
            "hint": "Use fallback",
        }
        assert format_error_dict(ValueError("bad input"), default_source="validation") == {
            "error": "bad input",
            "source": "validation",
        }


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

    def test_from_env_custom_cache_dir_and_timeouts(self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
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

    @pytest.mark.parametrize(
        ("env_var", "extreme_val"),
        [
            ("TPL_LOMBARDIA_GTFS_TTL_HOURS", "1e12"),
            ("TPL_LOMBARDIA_GTFS_TTL_HOURS", "87601"),
            ("TPL_LOMBARDIA_HTTP_TIMEOUT", "3601"),
            ("TPL_LOMBARDIA_GTFS_DOWNLOAD_TIMEOUT", "1e9"),
        ],
    )
    def test_from_env_rejects_excessive_upper_bounds(
        self, monkeypatch: pytest.MonkeyPatch, env_var: str, extreme_val: str
    ) -> None:
        for var in (
            "TPL_LOMBARDIA_ENABLE_BUSONE",
            "TPL_LOMBARDIA_GTFS_TTL_HOURS",
            "TPL_LOMBARDIA_HTTP_TIMEOUT",
            "TPL_LOMBARDIA_GTFS_DOWNLOAD_TIMEOUT",
        ):
            monkeypatch.delenv(var, raising=False)
        monkeypatch.setenv(env_var, extreme_val)
        with pytest.raises(ValueError, match=f"{env_var}.*<="):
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

        for fid in ("arriva", "italo"):
            assert "X-BusOne-Use: personal" in GTFS_FEEDS[fid].license
            assert "TPL_LOMBARDIA_ENABLE_BUSONE=0" in GTFS_FEEDS[fid].license

        atm_dict = GTFS_FEEDS["atm"].to_dict()
        assert atm_dict["feed_id"] == "atm"
        assert atm_dict["commercial_allowed"] is True
        assert isinstance(atm_dict["operators"], list)

    def test_busone_rt_feeds_catalog(self) -> None:
        expected_slugs = {"arriva", "brescia", "autoguidovie", "starmobility", "asf"}
        assert len(BUSONE_RT_FEEDS) == 5
        assert set(BUSONE_RT_FEEDS.keys()) == expected_slugs
        assert BUSONE_RT_FEEDS["arriva"].commercial_allowed is True
        assert "X-BusOne-Use: personal" in BUSONE_RT_FEEDS["arriva"].attribution
        assert "Brescia/Garda/Cremona" in BUSONE_RT_FEEDS["arriva"].name
        for slug in ("brescia", "autoguidovie", "starmobility", "asf"):
            spec = BUSONE_RT_FEEDS[slug]
            assert spec.commercial_allowed is False
            assert spec.trip_updates_url.endswith("/gtfs-rt/trip-updates.json")
            assert spec.vehicle_positions_url.endswith("/gtfs-rt/vehicle-positions.json")
            assert "BusOne" in spec.attribution
            assert spec.to_dict()["slug"] == slug

    def test_operator_coverage_non_empty_and_copy_isolation(self) -> None:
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

        copied = get_operator_coverage()
        assert copied == OPERATOR_COVERAGE
        original_operator = OPERATOR_COVERAGE[0]["operator"]
        copied[0]["operator"] = "MUTATED"
        copied.pop()
        assert OPERATOR_COVERAGE[0]["operator"] == original_operator
        assert len(OPERATOR_COVERAGE) == len(copied) + 1

        # Verify documented coverage accuracy details
        by_op = {row["operator"]: row for row in OPERATOR_COVERAGE}
        autoguidovie_row = next(r for k, r in by_op.items() if k.startswith("Autoguidovie"))
        for slug in ("cremona", "milanosudest", "monzabrianza", "crema", "paderno", "milanosudovest"):
            assert slug in autoguidovie_row["alerts"]
        assert "Pavia" in autoguidovie_row["alerts"]
        assert any("AMSC (Gallarate)" in op for op in by_op)
        trenord_row = next(r for k, r in by_op.items() if k.startswith("Trenord"))
        assert "viaggiatreno.it" in trenord_row["gaps_and_reasons"]
        assert "search_rail_stations" in trenord_row["gaps_and_reasons"]
        trenitalia_row = next(r for k, r in by_op.items() if k.startswith("Trenitalia"))
        assert "plan_rail_trip" in trenitalia_row["gaps_and_reasons"]
        assert "gtfs_stop_ephemeris('trenitalia')" in trenitalia_row["gaps_and_reasons"]
        assert "get_trenord_direttrici" not in trenitalia_row["gaps_and_reasons"]
        assert "gtfs_stop_ephemeris('trenord')" not in trenitalia_row["gaps_and_reasons"]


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

    def test_max_entries_eviction_expired_first_then_oldest(self, monkeypatch: pytest.MonkeyPatch) -> None:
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

    def test_invalid_max_entries_and_non_positive_or_non_finite_ttl(self) -> None:
        with pytest.raises(ValueError, match="max_entries must be >= 1"):
            TTLCache(max_entries=0)
        for bad_max in (True, False, 1.5, "5"):
            with pytest.raises(ValueError, match="max_entries must be an integer"):
                TTLCache(max_entries=bad_max)  # type: ignore[arg-type]
        cache = TTLCache(max_entries=2)
        cache.set("a", 1, ttl_seconds=10.0)
        cache.set("a", 2, ttl_seconds=0.0)
        assert cache.get("a") is None

        cache.set("nan_key", 1, ttl_seconds=float("nan"))
        cache.set("inf_key", 1, ttl_seconds=float("inf"))
        cache.set("neg_key", 1, ttl_seconds=-5.0)
        assert len(cache) == 0


class TestPureHelpers:
    def test_haversine_km(self) -> None:
        assert haversine_km(45.4642, 9.1900, 45.4642, 9.1900) == pytest.approx(0.0, abs=1e-9)
        # Milano Duomo to Bergamo center (~45.5 km)
        dist = haversine_km(45.4642, 9.1900, 45.6983, 9.6773)
        assert 43.0 < dist < 48.0
        # Antipodal points (exercises clamping of 'a' to [0.0, 1.0])
        antipodal = haversine_km(0.0, 0.0, 0.0, 180.0)
        assert antipodal == pytest.approx(20015.114, rel=1e-3)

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

    async def test_aclose_preserves_injected_client(self, tmp_path: Path) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"ok": True})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(_make_config(tmp_path), client=raw)
            await http.aclose()
            assert not raw.is_closed
            assert await http.get_json("https://example.it/ping", source="test") == {"ok": True}

        owned = HttpClient(_make_config(tmp_path))
        await owned.aclose()
        assert owned._client.is_closed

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

    async def test_relative_redirect_resolves_against_request_url_with_params(self, tmp_path: Path) -> None:
        seen_urls: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen_urls.append(str(request.url))
            if len(seen_urls) == 1:
                # Relative fragment/empty redirect preserves query params from request.url
                return httpx.Response(302, headers={"Location": "#done"})
            return httpx.Response(200, json={"preserved": True})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(_make_config(tmp_path), client=raw)
            data = await http.get_json(
                "https://example.it/api/search",
                source="test",
                params={"q": "milano"},
            )
            assert data == {"preserved": True}
            assert seen_urls[0] == "https://example.it/api/search?q=milano"
            assert seen_urls[1] == "https://example.it/api/search?q=milano#done"

    @pytest.mark.parametrize("status_code", [301, 302, 303])
    async def test_post_redirect_downgrades_to_get_and_drops_body(self, tmp_path: Path, status_code: int) -> None:
        seen: list[tuple[str, bytes, dict[str, str]]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen.append((request.method, request.content, dict(request.headers)))
            if len(seen) == 1:
                return httpx.Response(status_code, headers={"Location": "/result"})
            return httpx.Response(200, json={"downgraded": True})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(_make_config(tmp_path), client=raw)
            res = await http.post_json(
                "https://example.it/submit",
                source="test",
                json_body={"a": 1},
            )
            assert res == {"downgraded": True}
            assert seen[0][0] == "POST"
            assert seen[0][1] != b""
            assert seen[1][0] == "GET"
            assert seen[1][1] == b""
            assert "content-type" not in seen[1][2]
            assert "content-length" not in seen[1][2]

    async def test_invalid_url_and_malformed_redirect_location(self, tmp_path: Path) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(302, headers={"Location": "https://example.it:notaport/bad"})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(_make_config(tmp_path), client=raw)
            with pytest.raises(UpstreamError, match="Invalid URL"):
                await http.get_json("https://example.it:notaport/bad", source="test")
            with pytest.raises(UpstreamError, match=r"Invalid (redirect Location|URL in location header)"):
                await http.get_json("https://example.it/start", source="test")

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

    async def test_cross_origin_redirect_strips_sensitive_and_busone_headers(self, tmp_path: Path) -> None:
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
                headers={
                    "Authorization": "Bearer secret",
                    "X-BusOne-Client": BUSONE_CLIENT_HEADER,
                    "X-BusOne-Use": BUSONE_USE_HEADER,
                    "X-Requested-With": "XMLHttpRequest",
                    "X-Custom": "keep",
                },
            )
            assert res == {"ok": True}
            for hdr in ("authorization", "x-busone-client", "x-busone-use", "x-requested-with"):
                assert hdr in seen_headers[0]
                assert hdr not in seen_headers[1]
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

    async def test_get_json_caching_param_type_separation_and_nan_ttl(self, tmp_path: Path) -> None:
        calls = {"get": 0, "post": 0}
        captured_post: dict[str, Any] = {}

        def handler(request: httpx.Request) -> httpx.Response:
            if request.method == "GET":
                calls["get"] += 1
                return httpx.Response(200, json={"count": calls["get"], "q": str(request.url.query)})
            calls["post"] += 1
            captured_post["body"] = request.content.decode("utf-8")
            return httpx.Response(200, json={"posted": True})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(_make_config(tmp_path), client=raw)
            r1 = await http.get_json(
                "https://example.it/data",
                source="test",
                params={"flag": True},
                cache_ttl=60.0,
            )
            r2 = await http.get_json(
                "https://example.it/data",
                source="test",
                params={"flag": True},
                cache_ttl=60.0,
            )
            r3 = await http.get_json(
                "https://example.it/data",
                source="test",
                params={"flag": "True"},
                cache_ttl=60.0,
            )
            assert r1 == r2
            assert r3["count"] == 2
            assert calls["get"] == 2

            # NaN cache_ttl must bypass caching without raising or polluting cache
            r4 = await http.get_json(
                "https://example.it/data",
                source="test",
                params={"flag": True},
                cache_ttl=float("nan"),
            )
            assert r4["count"] == 3
            assert calls["get"] == 3

            p = await http.post_json("https://example.it/submit", source="test", json_body={"hello": "world"})
            assert p == {"posted": True}
            assert '"hello"' in captured_post["body"]

    async def test_get_text_utf8_bom_and_caching(self, tmp_path: Path) -> None:
        calls = [0]

        def handler(request: httpx.Request) -> httpx.Response:
            calls[0] += 1
            return httpx.Response(
                200,
                content=b"\xef\xbb\xbf<?xml version='1.0'?><rss/>",
                headers={"Content-Type": "application/xml; charset=utf-8"},
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(_make_config(tmp_path), client=raw)
            t1 = await http.get_text("https://example.it/feed.xml", source="test", cache_ttl=60.0)
            t2 = await http.get_text("https://example.it/feed.xml", source="test", cache_ttl=60.0)
            assert t1 == "<?xml version='1.0'?><rss/>"
            assert not t1.startswith("\ufeff")
            assert t2 == t1
            assert calls[0] == 1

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

    async def test_stream_to_file_cleanup_on_timeout_cancelled_and_oserror(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        class _FailingStream(httpx.AsyncByteStream):
            def __init__(self, exc: BaseException) -> None:
                self._exc = exc

            async def __aiter__(self):
                yield b"partial-data"
                raise self._exc

        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/req-timeout":
                raise httpx.ReadTimeout("request timed out")
            if request.url.path == "/stream-timeout":
                return httpx.Response(200, stream=_FailingStream(httpx.ReadTimeout("stream timed out")))
            if request.url.path == "/cancel":
                return httpx.Response(200, stream=_FailingStream(asyncio.CancelledError()))
            if request.url.path == "/ok":
                return httpx.Response(200, content=b"disk-write-will-fail")
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(_make_config(tmp_path), client=raw)

            # 1. Request-phase timeout uses TPL_LOMBARDIA_GTFS_DOWNLOAD_TIMEOUT hint
            dest_req_to = tmp_path / "dl" / "req_timeout.zip"
            with pytest.raises(UpstreamError) as req_exc:
                await http.stream_to_file("https://example.it/req-timeout", dest_req_to, source="gtfs")
            assert req_exc.value.hint is not None
            assert "TPL_LOMBARDIA_GTFS_DOWNLOAD_TIMEOUT" in req_exc.value.hint
            assert not dest_req_to.exists()

            # 2. Mid-stream timeout cleans up partial file and uses GTFS timeout hint
            dest_stream_to = tmp_path / "dl" / "stream_timeout.zip"
            with pytest.raises(UpstreamError) as stream_exc:
                await http.stream_to_file("https://example.it/stream-timeout", dest_stream_to, source="gtfs")
            assert stream_exc.value.hint is not None
            assert "TPL_LOMBARDIA_GTFS_DOWNLOAD_TIMEOUT" in stream_exc.value.hint
            assert not dest_stream_to.exists()

            # 3. CancelledError mid-stream cleans up partial file
            dest_cancel = tmp_path / "dl" / "cancel.zip"
            with pytest.raises(asyncio.CancelledError):
                await http.stream_to_file("https://example.it/cancel", dest_cancel, source="gtfs")
            assert not dest_cancel.exists()

            # 4. OSError during disk write cleans up partial file
            def _boom_write(fh: Any, data: bytes) -> None:
                raise OSError("No space left on device")

            monkeypatch.setattr("tpl_lombardia_mcp.http_client._write_chunk", _boom_write)
            dest_oserr = tmp_path / "dl" / "oserr.zip"
            with pytest.raises(OSError, match="No space left on device"):
                await http.stream_to_file("https://example.it/ok", dest_oserr, source="gtfs")
            assert not dest_oserr.exists()

    async def test_json_rejects_nan_and_infinity_constants(self, tmp_path: Path) -> None:
        payloads = {
            "/nan": b'{"v": NaN}',
            "/inf": b'{"v": Infinity}',
            "/ninf": b'{"v": -Infinity}',
        }

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, content=payloads[request.url.path])

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(_make_config(tmp_path), client=raw)
            for path in payloads:
                with pytest.raises(UpstreamError, match="Failed to decode JSON"):
                    await http.get_json(f"https://example.it{path}", source="test")
                with pytest.raises(UpstreamError, match="Failed to decode JSON"):
                    await http.post_json(f"https://example.it{path}", source="test", json_body={"a": 1})

    async def test_merge_headers_dedup_and_empty_location_fast_fail(self, tmp_path: Path) -> None:
        merged = _merge_headers(
            "default-ua",
            {"Accept": "text/plain", "accept": "application/json", "X-Test": "1", "x-test": "2"},
        )
        assert merged == {"accept": "application/json", "x-test": "2", "User-Agent": "default-ua"}

        merged_ua = _merge_headers("default-ua", {"User-Agent": "ua1", "user-agent": "ua2"})
        assert merged_ua == {"user-agent": "ua2"}

        calls = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal calls
            calls += 1
            return httpx.Response(302, headers={"Location": "   "})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(_make_config(tmp_path), client=raw)
            with pytest.raises(UpstreamError, match="Empty redirect Location"):
                await http.get_json("https://example.it/start", source="test")
            assert calls == 1

    async def test_close_and_maybe_unlink_suppresses_oserror_and_open_cancel_cleanup(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # 1. _close_and_maybe_unlink suppresses OSError on both close() and unlink()
        class _BrokenFile:
            def close(self) -> None:
                raise OSError("close failed")

        dest_dir = tmp_path / "cannot_unlink_dir"
        dest_dir.mkdir()
        _close_and_maybe_unlink(_BrokenFile(), dest_dir, unlink=True)  # type: ignore[arg-type]

        # 2. CancelledError arriving during asyncio.to_thread(_open_dest_file, ...) after file opened
        real_to_thread = asyncio.to_thread
        opened_fhs: list[Any] = []

        async def _cancel_after_open(func: Any, *args: Any, **kwargs: Any) -> Any:
            if func is _open_dest_file:
                fh = _open_dest_file(*args, **kwargs)
                opened_fhs.append(fh)
                raise asyncio.CancelledError()
            return await real_to_thread(func, *args, **kwargs)

        monkeypatch.setattr("tpl_lombardia_mcp.http_client.asyncio.to_thread", _cancel_after_open)

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, content=b"payload")

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(_make_config(tmp_path), client=raw)
            dest = tmp_path / "dl" / "cancel_open.zip"
            with pytest.raises(asyncio.CancelledError):
                await http.stream_to_file("https://example.it/file.zip", dest, source="gtfs")
            assert len(opened_fhs) == 1
            assert opened_fhs[0].closed is True
            assert not dest.exists()
