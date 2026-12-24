"""Unit tests for _utils.py, config.py, and http_client.py (zero network calls)."""

from __future__ import annotations

import asyncio
import threading
import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest

from conftest import ChunkStream, FailingStream, make_config, open_mock_http
from tpl_lombardia_mcp._utils import (
    FALSY_VALUES,
    HTML_SKIP_TAGS,
    TRUTHY_VALUES,
    WS_RE,
    clamp_int,
    clamp_limit,
    clean_str,
    format_error_dict,
    gather_catching_exceptions,
    get_str_field,
    localize_rome,
    normalize_optional_str,
    normalize_str_or_int,
    parse_date_rome,
    parse_rome_datetime,
    parse_time_hms,
    sanitize_coords,
    strip_html,
    to_bool,
    to_float,
    to_int,
    validate_coords,
    validate_proximity,
    validate_radius_km,
)
from tpl_lombardia_mcp._utils import ROME_TZ as UTILS_ROME_TZ
from tpl_lombardia_mcp._utils import UpstreamError as UtilsUpstreamError
from tpl_lombardia_mcp._utils import fold_text as utils_fold_text
from tpl_lombardia_mcp._utils import haversine_km as utils_haversine_km
from tpl_lombardia_mcp._utils import rome_now as utils_rome_now
from tpl_lombardia_mcp.config import (
    BUSONE_CLIENT_HEADER,
    BUSONE_DISABLE_NOTE,
    BUSONE_NON_COMMERCIAL_LICENSE,
    BUSONE_PERSONAL_USE_CAVEAT,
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
    _merge_headers,
    _StreamFileHandle,
    fold_text,
    haversine_km,
    rome_now,
)
from tpl_lombardia_mcp.http_client import ROME_TZ as HTTP_ROME_TZ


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

    def test_clamp_int(self) -> None:
        assert clamp_int(10, default=20) == 10
        assert clamp_int("15", default=20) == 15
        assert clamp_int("  0 ", default=30, min_value=0, max_value=1440, param_name="window_minutes") == 0
        assert clamp_int(-10, default=30, min_value=0, max_value=1440, param_name="window_minutes") == 0
        assert clamp_int(5000, default=30, min_value=0, max_value=1440, param_name="window_minutes") == 1440
        assert clamp_int(None, default=30, min_value=5, max_value=60, param_name="window_minutes") == 30
        assert clamp_int(None, default=200, min_value=5, max_value=60, param_name="window_minutes") == 60
        assert clamp_int(None, default=0, min_value=5, max_value=60, param_name="window_minutes") == 5

        with pytest.raises(ValueError, match="window_minutes must be an integer, got boolean"):
            clamp_int(True, default=10, param_name="window_minutes")
        with pytest.raises(ValueError, match="window_minutes must be an integer, got boolean"):
            clamp_int(False, default=10, param_name="window_minutes")
        for bad_val in (1.5, float("nan"), "", "   ", "1.5", "abc", "\u0661\u0660", [5]):
            with pytest.raises(ValueError, match="Invalid window_minutes"):
                clamp_int(bad_val, default=10, param_name="window_minutes")  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="min_value"):
            clamp_int(5, default=10, min_value=True)
        with pytest.raises(ValueError, match="max_value"):
            clamp_int(5, default=10, max_value=False)
        with pytest.raises(ValueError, match=r"max_value.*>= min_value"):
            clamp_int(5, default=10, min_value=20, max_value=10)
        with pytest.raises(ValueError, match="default"):
            clamp_int(5, default=True)
        with pytest.raises(ValueError, match="window_minutes must be an integer, not None"):
            clamp_int(None, default=10, param_name="window_minutes", allow_none=False)

    def test_clamp_limit(self) -> None:
        assert clamp_limit(10) == 10
        assert clamp_limit("15") == 15
        assert clamp_limit(0) == 1
        assert clamp_limit(-5) == 1
        assert clamp_limit(500, max_limit=100) == 100
        assert clamp_limit(None, default=25, max_limit=100) == 25
        assert clamp_limit(None, default=200, max_limit=50) == 50
        with pytest.raises(ValueError, match="limit must be an integer, not None"):
            clamp_limit(None, allow_none=False)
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

    def test_sanitize_coords(self) -> None:
        assert sanitize_coords(45.4642, 9.19) == (pytest.approx(45.4642), pytest.approx(9.19))
        assert sanitize_coords("45.4642", "9.19") == (pytest.approx(45.4642), pytest.approx(9.19))
        assert sanitize_coords(["45.4642"], ("9.19",), unwrap_list=True) == (
            pytest.approx(45.4642),
            pytest.approx(9.19),
        )
        assert sanitize_coords(["45.4642"], ["9.19"], unwrap_list=False) == (None, None)
        # Valid zero on a single axis (equator or prime meridian)
        assert sanitize_coords(0.0, 9.19) == (0.0, pytest.approx(9.19))
        assert sanitize_coords(45.0, 0.0) == (pytest.approx(45.0), 0.0)
        # Reject Gulf of Guinea (0, 0) sentinel
        assert sanitize_coords(0, 0) == (None, None)
        assert sanitize_coords(0.0, 0.0) == (None, None)
        assert sanitize_coords(-0.0, 0.0) == (None, None)
        assert sanitize_coords("0", "0.0") == (None, None)
        # Reject out-of-bounds, non-finite, missing, boolean
        assert sanitize_coords(90.1, 9.0) == (None, None)
        assert sanitize_coords(-90.1, 9.0) == (None, None)
        assert sanitize_coords(45.0, 180.1) == (None, None)
        assert sanitize_coords(45.0, -180.1) == (None, None)
        assert sanitize_coords(float("nan"), 9.0) == (None, None)
        assert sanitize_coords(45.0, float("inf")) == (None, None)
        assert sanitize_coords(45.0, None) == (None, None)
        assert sanitize_coords(None, 9.0) == (None, None)
        assert sanitize_coords(True, 9.0) == (None, None)
        assert sanitize_coords(45.0, False) == (None, None)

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
        assert validate_radius_km(5, required=True) == 5.0
        assert validate_radius_km(0.0, allow_zero=True) == 0.0
        assert validate_radius_km(500.0) == 500.0

        with pytest.raises(ValueError, match="radius_km is required"):
            validate_radius_km(None, required=True)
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

        # Fall-back DST fold=1 preserved when defaulting time on the same Rome date (2026-10-25 02:30+01:00)
        dst_fold1 = datetime(2026, 10, 25, 2, 30, 0, tzinfo=ROME_TZ, fold=1)
        assert dst_fold1.utcoffset() == timedelta(hours=1)
        res_same = parse_rome_datetime(None, None, now=dst_fold1)
        assert res_same.fold == 1
        assert res_same.isoformat() == "2026-10-25T02:30:00+01:00"
        res_from_utc = parse_rome_datetime(None, None, now=datetime(2026, 10, 25, 1, 30, 0, tzinfo=UTC))
        assert res_from_utc.fold == 1
        assert res_from_utc.isoformat() == "2026-10-25T02:30:00+01:00"
        res_explicit_same_date = parse_rome_datetime("2026-10-25", None, now=dst_fold1)
        assert res_explicit_same_date.fold == 1
        assert res_explicit_same_date.isoformat() == "2026-10-25T02:30:00+01:00"
        # Explicit time or different date resets fold to 0
        res_explicit_time = parse_rome_datetime(None, "02:30", now=dst_fold1)
        assert res_explicit_time.fold == 0
        assert res_explicit_time.isoformat() == "2026-10-25T02:30:00+02:00"
        res_other_date = parse_rome_datetime("2026-10-26", None, now=dst_fold1)
        assert res_other_date.fold == 0

    async def test_gather_catching_exceptions(self) -> None:
        async def _ok(val: int) -> int:
            return val

        async def _fail_exc() -> int:
            raise ValueError("boom")

        async def _fail_cancel() -> int:
            raise asyncio.CancelledError()

        results = await gather_catching_exceptions(_ok(1), _fail_exc(), _ok(3))
        assert results[0] == 1
        assert isinstance(results[1], ValueError)
        assert str(results[1]) == "boom"
        assert results[2] == 3

        with pytest.raises(asyncio.CancelledError):
            await gather_catching_exceptions(_ok(1), _fail_cancel())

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
        # XML-namespaced XHTML tags (e.g. Atom type="xhtml")
        assert strip_html("<ns0:script>bad()</ns0:script><ns0:p>A</ns0:p><ns0:p>B</ns0:p>") == "A B"
        assert strip_html("<ns0:style>.x{}</ns0:style><ns0:div>X<ns0:br/>Y</ns0:div>") == "X Y"
        assert strip_html('<ns0:script src="x.js"/><ns0:p>Keep</ns0:p>') == "Keep"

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

    def test_validate_proximity(self) -> None:
        assert validate_proximity(None, None, None) == (None, None)
        assert validate_proximity(45.4642, 9.19, None) == ((45.4642, 9.19), None)
        assert validate_proximity(45.4642, 9.19, None, default_radius_km=1.5) == ((45.4642, 9.19), 1.5)
        assert validate_proximity(45.4642, 9.19, 2.5, default_radius_km=1.5) == ((45.4642, 9.19), 2.5)

        with pytest.raises(ValueError, match="radius_km requires both lat and lon"):
            validate_proximity(None, None, 1.0)
        with pytest.raises(ValueError, match="provided together"):
            validate_proximity(45.4642, None, None)
        with pytest.raises(ValueError, match="provided together"):
            validate_proximity(None, 9.19, 1.0)
        with pytest.raises(ValueError, match="> 0"):
            validate_proximity(45.4642, 9.19, 0.0)
        with pytest.raises(ValueError, match=r"<= 50\.0"):
            validate_proximity(45.4642, 9.19, 60.0, max_radius_km=50.0)

    def test_normalize_str_or_int(self) -> None:
        assert normalize_str_or_int("  S01700  ", name="station_id") == "S01700"
        assert normalize_str_or_int(12345, name="station_id") == "12345"
        assert normalize_str_or_int(0, name="code", positive_int=False) == "0"
        assert normalize_str_or_int(-5, name="code", positive_int=False) == "-5"
        assert normalize_str_or_int(42, name="train_number", positive_int=True) == "42"
        assert normalize_str_or_int("  987  ", name="train_number", positive_int=True) == "987"
        assert normalize_str_or_int("S01700", name="station_id", positive_int=True) == "S01700"
        assert normalize_str_or_int(None, name="station_id", required=False) is None
        assert normalize_str_or_int("", name="station_id", required=False) is None
        assert normalize_str_or_int("   ", name="station_id", required=False) is None

        for empty in (None, "", "   "):
            with pytest.raises(ValueError, match="station_id must not be empty"):
                normalize_str_or_int(empty, name="station_id", required=True)
        for bad_bool in (True, False):
            with pytest.raises(ValueError, match="station_id must be a string or integer, not bool"):
                normalize_str_or_int(bad_bool, name="station_id")
        for non_pos in (0, -5, "0", " 000 ", "-5", "+0", "-0"):
            with pytest.raises(ValueError, match="train_number must be a positive integer"):
                normalize_str_or_int(non_pos, name="train_number", positive_int=True)
        for bad_type in (1.5, float("nan"), ["1"], {"a": 1}):
            with pytest.raises(ValueError, match="station_id must be a string or integer"):
                normalize_str_or_int(bad_type, name="station_id")

    def test_normalize_optional_str(self) -> None:
        assert normalize_optional_str(None, name="query") is None
        assert normalize_optional_str("", name="query") is None
        assert normalize_optional_str("   \t ", name="query") is None
        assert normalize_optional_str("  Milano Centrale  ", name="query") == "Milano Centrale"
        for bad in (123, True, 4.5, ["a"]):
            with pytest.raises(ValueError, match="query must be a string or None"):
                normalize_optional_str(bad, name="query")

    def test_localize_rome_and_shared_constants_reexports(self) -> None:
        winter = localize_rome(datetime(2026, 12, 24, 14, 0, 0, tzinfo=ROME_TZ).replace(tzinfo=None))
        assert winter.tzinfo == ROME_TZ
        assert winter.isoformat() == "2026-12-24T14:00:00+01:00"

        summer = localize_rome(datetime(2026, 7, 15, 9, 30, 0, tzinfo=ROME_TZ).replace(tzinfo=None))
        assert summer.isoformat() == "2026-07-15T09:30:00+02:00"

        ambiguous_naive = datetime(2026, 10, 25, 2, 30, 0, tzinfo=ROME_TZ).replace(tzinfo=None)
        ambiguous_f0 = localize_rome(ambiguous_naive, fold=0)
        ambiguous_f1 = localize_rome(ambiguous_naive, fold=1)
        assert ambiguous_f0.isoformat() == "2026-10-25T02:30:00+02:00"
        assert ambiguous_f1.isoformat() == "2026-10-25T02:30:00+01:00"

        from_utc = localize_rome(datetime(2026, 10, 25, 1, 30, 0, tzinfo=UTC))
        assert from_utc.isoformat() == "2026-10-25T02:30:00+01:00"
        assert from_utc.fold == 1

        # Shared constants and backwards-compatible re-exports
        assert isinstance(FALSY_VALUES, frozenset)
        assert set(FALSY_VALUES) == {"0", "false", "no", "off"}
        assert isinstance(TRUTHY_VALUES, frozenset)
        assert set(TRUTHY_VALUES) == {"1", "true", "yes", "on"}
        assert isinstance(HTML_SKIP_TAGS, frozenset)
        assert set(HTML_SKIP_TAGS) == {"script", "style"}
        assert WS_RE.sub(" ", "a   b\tc") == "a b c"
        assert UTILS_ROME_TZ is ROME_TZ is HTTP_ROME_TZ
        assert utils_rome_now is rome_now
        assert utils_haversine_km is haversine_km
        assert utils_fold_text is fold_text
        assert UtilsUpstreamError is UpstreamError


class TestConfigAndCatalogs:
    def test_from_env_defaults(self, clean_tpl_env: None, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
        monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "xdg"))

        cfg = Config.from_env()
        assert cfg.cache_dir == tmp_path / "xdg" / "tpl-lombardia-mcp"
        assert cfg.enable_busone is True
        assert cfg.gtfs_ttl_hours == 24.0
        assert cfg.http_timeout == 20.0
        assert cfg.gtfs_download_timeout == 120.0

    @pytest.mark.parametrize("raw_val", ["0", "false", "FALSE", "no", "off"])
    def test_from_env_disable_busone(self, clean_tpl_env: None, monkeypatch: pytest.MonkeyPatch, raw_val: str) -> None:
        monkeypatch.setenv("TPL_LOMBARDIA_ENABLE_BUSONE", raw_val)
        cfg = Config.from_env()
        assert cfg.enable_busone is False

    def test_from_env_custom_cache_dir_and_timeouts(
        self, clean_tpl_env: None, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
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

    def test_from_env_invalid_values(self, clean_tpl_env: None, monkeypatch: pytest.MonkeyPatch) -> None:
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
        self, clean_tpl_env: None, monkeypatch: pytest.MonkeyPatch, env_var: str, extreme_val: str
    ) -> None:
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
        self, clean_tpl_env: None, monkeypatch: pytest.MonkeyPatch, env_var: str, bad_float: str
    ) -> None:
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
            assert GTFS_FEEDS[fid].license == BUSONE_PERSONAL_USE_CAVEAT
            assert BUSONE_DISABLE_NOTE in GTFS_FEEDS[fid].license
        for fid in ("brescia", "autoguidovie", "starmobility", "asf", "trenitalia"):
            assert GTFS_FEEDS[fid].license == BUSONE_NON_COMMERCIAL_LICENSE

        atm_dict = GTFS_FEEDS["atm"].to_dict()
        assert atm_dict["feed_id"] == "atm"
        assert atm_dict["commercial_allowed"] is True
        assert isinstance(atm_dict["operators"], list)

    def test_busone_rt_feeds_catalog(self) -> None:
        expected_slugs = {"arriva", "brescia", "autoguidovie", "starmobility", "asf"}
        assert len(BUSONE_RT_FEEDS) == 5
        assert set(BUSONE_RT_FEEDS.keys()) == expected_slugs
        assert BUSONE_RT_FEEDS["arriva"].commercial_allowed is True
        assert BUSONE_RT_FEEDS["arriva"].attribution == "BusOne (https://busone.app) / Arriva Italia"
        assert BUSONE_RT_FEEDS["arriva"].license == BUSONE_PERSONAL_USE_CAVEAT
        assert BUSONE_DISABLE_NOTE in BUSONE_RT_FEEDS["arriva"].license
        assert BUSONE_RT_FEEDS["arriva"].to_dict()["license"] == BUSONE_PERSONAL_USE_CAVEAT
        for slug in ("brescia", "autoguidovie", "starmobility", "asf"):
            spec = BUSONE_RT_FEEDS[slug]
            assert spec.commercial_allowed is False
            assert spec.license == BUSONE_NON_COMMERCIAL_LICENSE
            assert spec.trip_updates_url.endswith("/gtfs-rt/trip-updates.json")
            assert spec.vehicle_positions_url.endswith("/gtfs-rt/vehicle-positions.json")
            assert "BusOne" in spec.attribution
            spec_dict = spec.to_dict()
            assert spec_dict["slug"] == slug
            assert spec_dict["license"] == BUSONE_NON_COMMERCIAL_LICENSE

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

        # Verify documented coverage metadata invariants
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
        trenitalia_gaps = trenitalia_row["gaps_and_reasons"]
        assert "search_rail_stations" in trenitalia_gaps
        assert "Trenord" in trenitalia_gaps
        assert "Lombardia" in trenitalia_gaps
        assert "plan_rail_trip" in trenitalia_gaps
        assert "gtfs_stop_ephemeris('trenitalia')" in trenitalia_gaps
        assert "get_trenord_direttrici" not in trenitalia_gaps
        assert "gtfs_stop_ephemeris('trenord')" not in trenitalia_gaps

        # Arriva feed accuracy: Cremona & Brescia covered, minimal Bergamo, no Lecco
        assert "Arriva Lecco" not in GTFS_FEEDS["arriva"].operators
        assert "no Lecco" in GTFS_FEEDS["arriva"].bacino
        assert "no Lecco" in BUSONE_RT_FEEDS["arriva"].bacino
        bergamo_arriva = next(r for r in OPERATOR_COVERAGE if r["bacino"] == "Bergamo" and "Arriva" in r["operator"])
        assert bergamo_arriva["static_gtfs"].startswith("partial")
        lecco_row = next(r for r in OPERATOR_COVERAGE if "Linee Lecco" in r["operator"])
        assert lecco_row["static_gtfs"].startswith("unavailable")
        assert lecco_row["realtime"].startswith("unavailable")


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

    def test_existing_key_overwrite_refreshes_recency(self, monkeypatch: pytest.MonkeyPatch) -> None:
        now = [200.0]
        monkeypatch.setattr("tpl_lombardia_mcp.http_client.time.monotonic", lambda: now[0])

        cache = TTLCache(max_entries=2)
        cache.set("a", "v1", ttl_seconds=10.0)
        cache.set("b", "v2", ttl_seconds=10.0)
        # Overwriting existing key 'a' updates value, refreshes TTL, and moves 'a' to most-recent
        now[0] = 205.0
        cache.set("a", "v1_updated", ttl_seconds=20.0)
        # Adding 'c' should now evict oldest ('b'), preserving 'a'
        cache.set("c", "v3", ttl_seconds=20.0)
        assert len(cache) == 2
        assert cache.get("b") is None
        assert cache.get("a") == "v1_updated"
        assert cache.get("c") == "v3"
        # 'a' survived past original expiry (210.0) because TTL was refreshed to 225.0
        now[0] = 215.0
        assert cache.get("a") == "v1_updated"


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
        enabled_http = HttpClient(make_config(tmp_path, enable_busone=True))
        headers = enabled_http.busone_headers()
        assert headers["X-BusOne-Client"] == BUSONE_CLIENT_HEADER
        assert headers["X-BusOne-Use"] == BUSONE_USE_HEADER
        await enabled_http.aclose()

        disabled_http = HttpClient(make_config(tmp_path, enable_busone=False))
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
            http = HttpClient(make_config(tmp_path), client=raw)
            await http.aclose()
            assert not raw.is_closed
            assert await http.get_json("https://example.it/ping", source="test") == {"ok": True}

        owned = HttpClient(make_config(tmp_path))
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
            http = HttpClient(make_config(tmp_path), client=raw)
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
            http = HttpClient(make_config(tmp_path), client=raw)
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
            http = HttpClient(make_config(tmp_path), client=raw)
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
            http = HttpClient(make_config(tmp_path), client=raw)
            with pytest.raises(UpstreamError, match="Invalid URL"):
                await http.get_json("https://example.it:notaport/bad", source="test")
            with pytest.raises(UpstreamError, match=r"Invalid (redirect Location|URL in location header)"):
                await http.get_json("https://example.it/start", source="test")

    async def test_redirect_to_http_rejected(self, tmp_path: Path) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(302, headers={"Location": "http://insecure.example.it/data"})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(make_config(tmp_path), client=raw)
            with pytest.raises(UpstreamError) as exc_info:
                await http.get_json("https://example.it/start", source="test")
            assert "non-HTTPS" in exc_info.value.message

    async def test_direct_http_url_rejected(self, tmp_path: Path) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(make_config(tmp_path), client=raw)
            with pytest.raises(UpstreamError, match="non-HTTPS"):
                await http.get_text("http://example.it/plain", source="test")

    async def test_too_many_redirects_rejected(self, tmp_path: Path) -> None:
        hop = [0]

        def handler(request: httpx.Request) -> httpx.Response:
            hop[0] += 1
            return httpx.Response(302, headers={"Location": f"https://example.it/hop/{hop[0]}"})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(make_config(tmp_path), client=raw)
            with pytest.raises(UpstreamError, match=f"maximum redirects \\({MAX_REDIRECTS}\\)"):
                await http.get_json("https://example.it/hop/0", source="test")
            assert hop[0] == MAX_REDIRECTS + 1

    async def test_max_bytes_rejected_by_content_length_and_body(self, tmp_path: Path) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/declared":
                return httpx.Response(
                    200,
                    content=b"0123456789",
                    headers={"Content-Length": "9999"},
                )
            # No Content-Length header -> exercises streaming byte-counter cap
            return httpx.Response(200, stream=ChunkStream([b"x" * 60, b"y" * 60]))

        async with open_mock_http(handler, tmp_path=tmp_path) as http:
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
            http = HttpClient(make_config(tmp_path), client=raw)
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
            http = HttpClient(make_config(tmp_path), client=raw)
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
            http = HttpClient(make_config(tmp_path), client=raw)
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
            http = HttpClient(make_config(tmp_path), client=raw)
            t1 = await http.get_text("https://example.it/feed.xml", source="test", cache_ttl=60.0)
            t2 = await http.get_text("https://example.it/feed.xml", source="test", cache_ttl=60.0)
            assert t1 == "<?xml version='1.0'?><rss/>"
            assert not t1.startswith("\ufeff")
            assert t2 == t1
            assert calls[0] == 1

    async def test_stream_to_file_ok_304_and_max_bytes_cleanup(self, tmp_path: Path) -> None:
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
                return httpx.Response(200, stream=ChunkStream([b"A" * 60, b"B" * 60]))
            return httpx.Response(404)

        async with open_mock_http(handler, tmp_path=tmp_path) as http:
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
        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/req-timeout":
                raise httpx.ReadTimeout("request timed out")
            if request.url.path == "/stream-timeout":
                return httpx.Response(
                    200,
                    stream=FailingStream(httpx.ReadTimeout("stream timed out"), initial_chunk=b"partial-data"),
                )
            if request.url.path == "/cancel":
                return httpx.Response(
                    200,
                    stream=FailingStream(asyncio.CancelledError(), initial_chunk=b"partial-data"),
                )
            if request.url.path == "/ok":
                return httpx.Response(200, content=b"disk-write-will-fail")
            return httpx.Response(404)

        async with open_mock_http(handler, tmp_path=tmp_path) as http:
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
            real_open_raw = _StreamFileHandle._open_raw

            class _FailingWriteFile:
                def __init__(self, inner: Any) -> None:
                    self._inner = inner

                def write(self, data: bytes) -> int:
                    raise OSError("No space left on device")

                def close(self) -> None:
                    self._inner.close()

            def _open_failing_file(self_handle: _StreamFileHandle) -> Any:
                return _FailingWriteFile(real_open_raw(self_handle))

            monkeypatch.setattr(_StreamFileHandle, "_open_raw", _open_failing_file)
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
            http = HttpClient(make_config(tmp_path), client=raw)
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
            http = HttpClient(make_config(tmp_path), client=raw)
            with pytest.raises(UpstreamError, match="Empty redirect Location"):
                await http.get_json("https://example.it/start", source="test")
            assert calls == 1

    async def test_stream_file_handle_abort_suppresses_errors_and_open_cancel_cleanup(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # 1. abort_cleanup suppresses OSError and ValueError on close() and OSError on unlink()
        class _BrokenFile:
            def close(self) -> None:
                raise OSError("close failed")

        dest_dir = tmp_path / "cannot_unlink_dir"
        dest_dir.mkdir()
        broken_handle = _StreamFileHandle(dest_dir)
        broken_handle._fh = _BrokenFile()  # type: ignore[assignment]
        broken_handle._opened = True
        broken_handle.abort_cleanup(unlink=True)

        # Late open() / write() after abort_cleanup() are safe no-ops
        late_dest = tmp_path / "dl" / "never_created.zip"
        late_handle = _StreamFileHandle(late_dest)
        late_handle.abort_cleanup(unlink=True)
        late_handle.open()
        late_handle.write(b"ignored")
        assert not late_dest.exists()

        # 2. CancelledError arriving during asyncio.to_thread(handle.open) after file opened
        real_to_thread = asyncio.to_thread
        real_open_raw = _StreamFileHandle._open_raw
        opened_fhs: list[Any] = []

        def _tracking_open_raw(self_handle: _StreamFileHandle) -> Any:
            fh = real_open_raw(self_handle)
            opened_fhs.append(fh)
            return fh

        monkeypatch.setattr(_StreamFileHandle, "_open_raw", _tracking_open_raw)

        async def _cancel_after_open(func: Any, *args: Any, **kwargs: Any) -> Any:
            if getattr(func, "__name__", None) == "open":
                func(*args, **kwargs)
                raise asyncio.CancelledError()
            return await real_to_thread(func, *args, **kwargs)

        monkeypatch.setattr("tpl_lombardia_mcp.http_client.asyncio.to_thread", _cancel_after_open)

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, content=b"payload")

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(make_config(tmp_path), client=raw)
            dest = tmp_path / "dl" / "cancel_open.zip"
            with pytest.raises(asyncio.CancelledError):
                await http.stream_to_file("https://example.it/file.zip", dest, source="gtfs")
            assert len(opened_fhs) == 1
            assert opened_fhs[0].closed is True
            assert not dest.exists()

    async def test_get_json_cache_immutability_and_same_url_isolation_with_get_text(self, tmp_path: Path) -> None:
        calls = [0]

        def handler(request: httpx.Request) -> httpx.Response:
            calls[0] += 1
            return httpx.Response(200, content=b'{"items": [1, 2], "meta": {"ok": true}}')

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(make_config(tmp_path), client=raw)
            url = "https://example.it/shared"
            j1 = await http.get_json(url, source="test", cache_ttl=60.0)
            assert j1 == {"items": [1, 2], "meta": {"ok": True}}
            # Mutate returned dict and nested list/dict
            j1["items"].append(999)
            j1["meta"]["ok"] = False
            j1["injected"] = "poison"

            # Second hit returns fresh decoded copy unaffected by caller mutation
            j2 = await http.get_json(url, source="test", cache_ttl=60.0)
            assert j2 == {"items": [1, 2], "meta": {"ok": True}}
            assert calls[0] == 1

            # Calling get_text on the exact same URL must not collide with get_json cache entry
            t1 = await http.get_text(url, source="test", cache_ttl=60.0)
            assert isinstance(t1, str)
            assert t1 == '{"items": [1, 2], "meta": {"ok": true}}'
            assert calls[0] == 2

            # Both caches remain independently usable
            t2 = await http.get_text(url, source="test", cache_ttl=60.0)
            j3 = await http.get_json(url, source="test", cache_ttl=60.0)
            assert t2 == t1
            assert j3 == {"items": [1, 2], "meta": {"ok": True}}
            assert calls[0] == 2

    @pytest.mark.parametrize("status_code", [204, 206])
    async def test_http_204_and_206_rejected_across_methods(self, tmp_path: Path, status_code: int) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/created":
                return httpx.Response(201, json={"created": True})
            return httpx.Response(status_code, content=b"" if status_code == 204 else b"partial")

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(make_config(tmp_path), client=raw)

            with pytest.raises(UpstreamError) as j_exc:
                await http.get_json("https://example.it/res", source="test")
            assert j_exc.value.status_code == status_code

            with pytest.raises(UpstreamError) as t_exc:
                await http.get_text("https://example.it/res", source="test")
            assert t_exc.value.status_code == status_code

            dest = tmp_path / "dl" / f"status_{status_code}.zip"
            with pytest.raises(UpstreamError) as s_exc:
                await http.stream_to_file("https://example.it/res", dest, source="gtfs")
            assert s_exc.value.status_code == status_code
            assert not dest.exists()

            with pytest.raises(UpstreamError) as p_exc:
                await http.post_json("https://example.it/res", source="test", json_body={"a": 1})
            assert p_exc.value.status_code == status_code

            # post_json still accepts HTTP 201 Created
            created = await http.post_json("https://example.it/created", source="test", json_body={"a": 1})
            assert created == {"created": True}

    @pytest.mark.parametrize("bad_max_bytes", [0, -5, False, True, 1.5])
    async def test_invalid_max_bytes_raises_value_error(self, tmp_path: Path, bad_max_bytes: Any) -> None:
        calls = [0]

        def handler(request: httpx.Request) -> httpx.Response:
            calls[0] += 1
            return httpx.Response(200, json={"ok": True})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(make_config(tmp_path), client=raw)

            with pytest.raises(ValueError, match="max_bytes must be a positive integer"):
                await http.get_json("https://example.it/a", source="test", max_bytes=bad_max_bytes)
            with pytest.raises(ValueError, match="max_bytes must be a positive integer"):
                await http.post_json("https://example.it/a", source="test", max_bytes=bad_max_bytes)
            with pytest.raises(ValueError, match="max_bytes must be a positive integer"):
                await http.get_text("https://example.it/a", source="test", max_bytes=bad_max_bytes)
            with pytest.raises(ValueError, match="max_bytes must be a positive integer"):
                await http.stream_to_file(
                    "https://example.it/a",
                    tmp_path / "dl" / "bad.zip",
                    source="gtfs",
                    max_bytes=bad_max_bytes,
                )
            assert calls[0] == 0

            # Direct _read_bounded_bytes validation also rejects invalid max_bytes and closes response
            resp = httpx.Response(200, content=b"ok", request=httpx.Request("GET", "https://example.it/a"))
            with pytest.raises(ValueError, match="max_bytes must be a positive integer"):
                await http._read_bounded_bytes(resp, source="test", max_bytes=bad_max_bytes)
            assert resp.is_closed

    async def test_deeply_nested_json_recursion_error_becomes_upstream_error(self, tmp_path: Path) -> None:
        deep = b"[" * 20_000 + b"]" * 20_000

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, content=deep)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(make_config(tmp_path), client=raw)
            with pytest.raises(UpstreamError, match="Failed to decode JSON"):
                await http.get_json("https://example.it/deep", source="test")
            with pytest.raises(UpstreamError, match="Failed to decode JSON"):
                await http.post_json("https://example.it/deep", source="test", json_body={})

    async def test_stream_errors_mid_stream_and_multichunk_flush(self, tmp_path: Path) -> None:
        big_chunks = [b"A" * 150_000, b"B" * 150_000, b"C" * 10_000]

        def handler(request: httpx.Request) -> httpx.Response:
            path = request.url.path
            if path == "/read-timeout":
                return httpx.Response(200, stream=FailingStream(httpx.ReadTimeout("read timed out")))
            if path == "/read-http-err":
                return httpx.Response(200, stream=FailingStream(httpx.RemoteProtocolError("broken pipe")))
            if path == "/read-stream-err":
                return httpx.Response(200, stream=FailingStream(httpx.StreamClosed()))
            if path == "/big":
                return httpx.Response(200, stream=ChunkStream(big_chunks))
            if path == "/bad-charset":
                return httpx.Response(
                    200,
                    content=b"\xef\xbb\xbfCiao Milano",
                    headers={"Content-Type": "text/plain; charset=nonexistent-encoding-xyz"},
                )
            if path == "/post-fail":
                return httpx.Response(503, content=b"unavailable")
            return httpx.Response(404)

        async with open_mock_http(handler, tmp_path=tmp_path) as http:
            # Mid-stream TimeoutException / HTTPError / StreamError in _read_bounded_bytes
            with pytest.raises(UpstreamError) as to_exc:
                await http.get_text("https://example.it/read-timeout", source="test")
            assert to_exc.value.hint is not None
            assert "TPL_LOMBARDIA_HTTP_TIMEOUT" in to_exc.value.hint

            with pytest.raises(UpstreamError, match="Error reading response"):
                await http.get_text("https://example.it/read-http-err", source="test")

            with pytest.raises(UpstreamError, match="Error reading response"):
                await http.get_json("https://example.it/read-stream-err", source="test")

            # Mid-stream HTTPError & StreamError in stream_to_file clean up partial file
            dest_http_err = tmp_path / "dl" / "http_err.zip"
            with pytest.raises(UpstreamError, match="HTTP error streaming download"):
                await http.stream_to_file("https://example.it/read-http-err", dest_http_err, source="gtfs")
            assert not dest_http_err.exists()

            dest_stream_err = tmp_path / "dl" / "stream_err.zip"
            with pytest.raises(UpstreamError, match="HTTP error streaming download"):
                await http.stream_to_file("https://example.it/read-stream-err", dest_stream_err, source="gtfs")
            assert not dest_stream_err.exists()

            # Multi-chunk _STREAM_BUFFER_BYTES (>256 KB) flush in stream_to_file
            dest_big = tmp_path / "dl" / "big.zip"
            meta = await http.stream_to_file("https://example.it/big", dest_big, source="gtfs")
            expected = b"".join(big_chunks)
            assert meta["status_code"] == 200
            assert meta["bytes_written"] == len(expected)
            assert dest_big.read_bytes() == expected

            # Unknown charset LookupError fallback to utf-8-sig in get_text
            text = await http.get_text("https://example.it/bad-charset", source="test")
            assert text == "Ciao Milano"

            # post_json non-2xx error
            with pytest.raises(UpstreamError) as post_exc:
                await http.post_json("https://example.it/post-fail", source="test", json_body={"x": 1})
            assert post_exc.value.status_code == 503

    async def test_stream_to_file_cancellation_race_slow_write_and_slow_open(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, content=b"chunk-payload-data")

        # 1. Slow in-flight write() when CancelledError fires: serialized by lock, no RuntimeError/ValueError
        write_entered = threading.Event()
        write_errors: list[BaseException] = []
        opened_fhs: list[Any] = []
        real_open_raw = _StreamFileHandle._open_raw

        class _SlowWriteFile:
            def __init__(self, inner: Any) -> None:
                self._inner = inner

            @property
            def closed(self) -> bool:
                return bool(self._inner.closed)

            def write(self, data: bytes) -> int:
                write_entered.set()
                time.sleep(0.05)
                try:
                    return int(self._inner.write(data))
                except BaseException as exc:  # pragma: no cover - regression guard
                    write_errors.append(exc)
                    raise

            def close(self) -> None:
                self._inner.close()

        def _open_slow_write(self_handle: _StreamFileHandle) -> Any:
            fh = _SlowWriteFile(real_open_raw(self_handle))
            opened_fhs.append(fh)
            return fh

        monkeypatch.setattr(_StreamFileHandle, "_open_raw", _open_slow_write)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(make_config(tmp_path), client=raw)
            dest_write = tmp_path / "dl" / "race_write.zip"
            task = asyncio.create_task(http.stream_to_file("https://example.it/file.zip", dest_write, source="gtfs"))
            await asyncio.to_thread(write_entered.wait, 5.0)
            assert write_entered.is_set()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert write_errors == []
            assert len(opened_fhs) == 1
            assert opened_fhs[0].closed is True
            assert not dest_write.exists()

        # 2. Slow in-flight _open_raw() when CancelledError fires: immediately closed & unlinked
        open_entered = threading.Event()
        slow_opened_fhs: list[Any] = []

        def _slow_open_raw(self_handle: _StreamFileHandle) -> Any:
            open_entered.set()
            time.sleep(0.05)
            fh = real_open_raw(self_handle)
            slow_opened_fhs.append(fh)
            return fh

        monkeypatch.setattr(_StreamFileHandle, "_open_raw", _slow_open_raw)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(make_config(tmp_path), client=raw)
            dest_open = tmp_path / "dl" / "race_open.zip"
            task2 = asyncio.create_task(http.stream_to_file("https://example.it/file.zip", dest_open, source="gtfs"))
            await asyncio.to_thread(open_entered.wait, 5.0)
            assert open_entered.is_set()
            task2.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task2
            assert len(slow_opened_fhs) == 1
            assert slow_opened_fhs[0].closed is True
            assert not dest_open.exists()

    async def test_non_ascii_request_header_wrapped_as_upstream_error(self, tmp_path: Path) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"ok": True})

        bad_headers = {"If-None-Match": "\xe9"}
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(make_config(tmp_path), client=raw)
            with pytest.raises(UpstreamError, match="Failed to build HTTP request"):
                await http.get_json("https://example.it/data", source="test", headers=bad_headers)
            with pytest.raises(UpstreamError, match="Failed to build HTTP request"):
                await http.get_text("https://example.it/data", source="test", headers=bad_headers)
            with pytest.raises(UpstreamError, match="Failed to build HTTP request"):
                await http.stream_to_file(
                    "https://example.it/feed.zip",
                    tmp_path / "dl" / "non_ascii.zip",
                    source="gtfs",
                    headers=bad_headers,
                )

    async def test_get_json_and_get_text_validator_prevents_cache_poisoning(self, tmp_path: Path) -> None:
        json_calls = [0]
        text_calls = [0]

        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/items.json":
                json_calls[0] += 1
                if json_calls[0] == 1:
                    return httpx.Response(200, content=b'{"wrong": true}')
                return httpx.Response(200, content=b'{"items": [1, 2]}')
            if request.url.path == "/feed.xml":
                text_calls[0] += 1
                if text_calls[0] == 1:
                    return httpx.Response(200, content=b"<html>WAF block</html>")
                return httpx.Response(200, content=b"<rss><channel/></rss>")
            return httpx.Response(404)

        def _validate_json(payload: Any) -> None:
            if not isinstance(payload, dict) or not isinstance(payload.get("items"), list):
                raise UpstreamError("test", "Missing items list")

        def _validate_text(body: str) -> None:
            if not body.lstrip().startswith("<rss"):
                raise UpstreamError("test", "Expected RSS payload")

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(make_config(tmp_path), client=raw)

            # Invalid JSON response raises UpstreamError and does NOT poison cache
            with pytest.raises(UpstreamError, match="Missing items list"):
                await http.get_json(
                    "https://example.it/items.json",
                    source="test",
                    cache_ttl=60.0,
                    validator=_validate_json,
                )
            assert json_calls[0] == 1

            # Next call fetches fresh valid response and caches immutable bytes
            first_valid = await http.get_json(
                "https://example.it/items.json",
                source="test",
                cache_ttl=60.0,
                validator=_validate_json,
            )
            assert first_valid == {"items": [1, 2]}
            assert json_calls[0] == 2

            # Caller mutation does not corrupt cached bytes on subsequent cache hit
            first_valid["items"].append(999)
            second_valid = await http.get_json(
                "https://example.it/items.json",
                source="test",
                cache_ttl=60.0,
                validator=_validate_json,
            )
            assert second_valid == {"items": [1, 2]}
            assert json_calls[0] == 2

            # Invalid text response raises UpstreamError and does NOT poison cache
            with pytest.raises(UpstreamError, match="Expected RSS payload"):
                await http.get_text(
                    "https://example.it/feed.xml",
                    source="test",
                    cache_ttl=60.0,
                    validator=_validate_text,
                )
            assert text_calls[0] == 1

            # Valid text response is cached and reused on subsequent hit
            t1 = await http.get_text(
                "https://example.it/feed.xml",
                source="test",
                cache_ttl=60.0,
                validator=_validate_text,
            )
            t2 = await http.get_text(
                "https://example.it/feed.xml",
                source="test",
                cache_ttl=60.0,
                validator=_validate_text,
            )
            assert t1 == "<rss><channel/></rss>"
            assert t2 == t1
            assert text_calls[0] == 2
