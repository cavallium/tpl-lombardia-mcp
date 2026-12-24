"""Shared internal parsing, validation, HTML stripping, and error formatting utilities."""

from __future__ import annotations

import asyncio
import math
import re
from collections.abc import Awaitable, Mapping
from datetime import date, datetime
from html.parser import HTMLParser
from typing import Any, Literal, overload

from .config import ROME_TZ
from .http_client import UpstreamError, rome_now

_BOOL_TRUE = frozenset({"1", "true", "yes", "on"})
_BOOL_FALSE = frozenset({"0", "false", "no", "off", ""})

_ISO_DATE_RE = re.compile(r"(\d{4})-(\d{2})-(\d{2})", re.ASCII)
_IT_DATE_RE = re.compile(r"(\d{2})/(\d{2})/(\d{4})", re.ASCII)
_COMPACT_DATE_RE = re.compile(r"(\d{4})(\d{2})(\d{2})", re.ASCII)
_TIME_HMS_RE = re.compile(r"(\d{1,2}):(\d{2})(?::(\d{2}))?", re.ASCII)

_WS_RE = re.compile(r"\s+")
_SKIP_TAGS = frozenset({"script", "style"})
_BLOCK_TAGS = frozenset(
    {
        "p",
        "div",
        "br",
        "li",
        "tr",
        "td",
        "th",
        "h1",
        "h2",
        "h3",
        "h4",
        "h5",
        "h6",
        "section",
        "article",
        "header",
        "footer",
        "blockquote",
        "hr",
    }
)


class _HTMLStripper(HTMLParser):
    """Single-pass HTML-to-text parser that avoids double-unescaping entities."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self._skip_depth = 0

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        lowered = tag.rsplit(":", 1)[-1].lower()
        if lowered in _SKIP_TAGS:
            self._skip_depth += 1
        elif self._skip_depth == 0 and lowered in _BLOCK_TAGS:
            self.parts.append(" ")

    def handle_endtag(self, tag: str) -> None:
        lowered = tag.rsplit(":", 1)[-1].lower()
        if lowered in _SKIP_TAGS:
            if self._skip_depth > 0:
                self._skip_depth -= 1
        elif self._skip_depth == 0 and lowered in _BLOCK_TAGS:
            self.parts.append(" ")

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        lowered = tag.rsplit(":", 1)[-1].lower()
        if self._skip_depth == 0 and lowered in _BLOCK_TAGS:
            self.parts.append(" ")

    def handle_data(self, data: str) -> None:
        if self._skip_depth == 0 and data:
            self.parts.append(data)


def clean_str(val: Any) -> str | None:
    """Return a stripped non-empty string for scalar text/numeric values, else ``None``."""
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, str):
        cleaned = val.strip()
        return cleaned or None
    if isinstance(val, int):
        return str(val)
    if isinstance(val, float):
        return str(val) if math.isfinite(val) else None
    return None


def get_str_field(mapping: Mapping[str, Any], *keys: str) -> str | None:
    """Return the first non-empty cleaned string among ``keys`` in ``mapping``."""
    for key in keys:
        if key in mapping:
            cleaned = clean_str(mapping[key])
            if cleaned is not None:
                return cleaned
    return None


def to_int(val: Any) -> int | None:
    """Coerce a numeric value or string to ``int``, rejecting booleans and non-finite floats."""
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, int):
        return val
    if isinstance(val, float):
        return int(val) if math.isfinite(val) else None
    if isinstance(val, str):
        cleaned = val.strip()
        if not cleaned:
            return None
        try:
            return int(cleaned)
        except ValueError:
            try:
                parsed = float(cleaned)
            except (TypeError, ValueError, OverflowError):
                return None
            return int(parsed) if math.isfinite(parsed) else None
    try:
        return int(val)
    except (TypeError, ValueError, OverflowError):
        return None


def to_float(val: Any, *, unwrap_list: bool = False) -> float | None:
    """Coerce a numeric value or string to a finite ``float``, rejecting booleans."""
    if unwrap_list and isinstance(val, (list, tuple)):
        if len(val) != 1:
            return None
        val = val[0]
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, str):
        val = val.strip()
        if not val:
            return None
    try:
        out = float(val)
    except (TypeError, ValueError, OverflowError):
        return None
    return out if math.isfinite(out) else None


def to_bool(val: Any, *, default: bool = False) -> bool:
    """Coerce common boolean, numeric, and string representations to ``bool``."""
    if isinstance(val, bool):
        return val
    if isinstance(val, int):
        return val != 0
    if isinstance(val, float):
        if not math.isfinite(val):
            return default
        return val != 0.0
    if isinstance(val, str):
        normalized = val.strip().lower()
        if normalized in _BOOL_TRUE:
            return True
        if normalized in _BOOL_FALSE:
            return False
    return default


def clamp_int(
    value: int | str | None,
    *,
    default: int,
    min_value: int = 1,
    max_value: int = 100,
    param_name: str = "limit",
) -> int:
    """Validate and clamp an integer parameter to ``[min_value, max_value]``."""
    if isinstance(min_value, bool) or not isinstance(min_value, int):
        raise ValueError(f"min_value must be an integer, got {min_value!r}.")
    if isinstance(max_value, bool) or not isinstance(max_value, int):
        raise ValueError(f"max_value must be an integer, got {max_value!r}.")
    if max_value < min_value:
        raise ValueError(f"max_value ({max_value}) must be >= min_value ({min_value}).")
    if isinstance(default, bool) or not isinstance(default, int):
        raise ValueError(f"default must be an integer, got {default!r}.")
    if value is None:
        return max(min_value, min(default, max_value))
    if isinstance(value, bool):
        raise ValueError(f"{param_name} must be an integer, got boolean {value!r}.")
    if isinstance(value, int):
        val = value
    elif isinstance(value, str):
        cleaned = value.strip()
        if not cleaned or not cleaned.isascii():
            raise ValueError(f"Invalid {param_name} value: {value!r}.")
        try:
            val = int(cleaned)
        except ValueError as exc:
            raise ValueError(f"Invalid {param_name} value: {value!r}.") from exc
    else:
        raise ValueError(f"Invalid {param_name} value: {value!r}.")
    return max(min_value, min(val, max_value))


def clamp_limit(limit: int | str | None, *, default: int = 20, max_limit: int = 100) -> int:
    """Validate and clamp a limit integer to ``[1, max_limit]``."""
    if isinstance(max_limit, bool) or not isinstance(max_limit, int) or max_limit < 1:
        raise ValueError(f"max_limit must be >= 1, got {max_limit!r}.")
    return clamp_int(limit, default=default, min_value=1, max_value=max_limit, param_name="limit")


def sanitize_coords(
    lat: Any,
    lon: Any,
    *,
    unwrap_list: bool = False,
) -> tuple[float | None, float | None]:
    """Coerce upstream coordinates to WGS84 floats, rejecting ``(0.0, 0.0)`` and out-of-bounds values."""
    lat_f = to_float(lat, unwrap_list=unwrap_list)
    lon_f = to_float(lon, unwrap_list=unwrap_list)
    if lat_f is None or lon_f is None:
        return (None, None)
    if (lat_f == 0.0 and lon_f == 0.0) or not (-90.0 <= lat_f <= 90.0 and -180.0 <= lon_f <= 180.0):
        return (None, None)
    return (lat_f, lon_f)


@overload
def validate_coords(
    lat: float | None,
    lon: float | None,
    *,
    required: Literal[True],
) -> tuple[float, float]: ...


@overload
def validate_coords(
    lat: float | None,
    lon: float | None,
    *,
    required: Literal[False] = False,
) -> tuple[float, float] | None: ...


@overload
def validate_coords(
    lat: float | None,
    lon: float | None,
    *,
    required: bool,
) -> tuple[float, float] | None: ...


def validate_coords(
    lat: float | None,
    lon: float | None,
    *,
    required: bool = False,
) -> tuple[float, float] | None:
    """Validate optional or required WGS84 latitude/longitude coordinates."""
    if lat is None and lon is None:
        if required:
            raise ValueError("Both lat and lon are required.")
        return None
    if lat is None or lon is None:
        raise ValueError("Both lat and lon must be provided together.")
    if isinstance(lat, bool) or isinstance(lon, bool):
        raise ValueError("lat and lon must be numeric coordinates, not booleans.")
    try:
        lat_f = float(lat)
        lon_f = float(lon)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"lat and lon must be numeric coordinates, got ({lat!r}, {lon!r}).") from exc
    if not math.isfinite(lat_f) or not math.isfinite(lon_f):
        raise ValueError(f"lat and lon must be finite numbers, got ({lat!r}, {lon!r}).")
    if not (-90.0 <= lat_f <= 90.0):
        raise ValueError(f"lat must be between -90 and 90, got {lat_f}.")
    if not (-180.0 <= lon_f <= 180.0):
        raise ValueError(f"lon must be between -180 and 180, got {lon_f}.")
    return (lat_f, lon_f)


@overload
def validate_radius_km(
    radius_km: float | None,
    *,
    allow_zero: bool = False,
    max_km: float = 500.0,
    required: Literal[True],
) -> float: ...


@overload
def validate_radius_km(
    radius_km: float | None,
    *,
    allow_zero: bool = False,
    max_km: float = 500.0,
    required: Literal[False] = False,
) -> float | None: ...


@overload
def validate_radius_km(
    radius_km: float | None,
    *,
    allow_zero: bool = False,
    max_km: float = 500.0,
    required: bool,
) -> float | None: ...


def validate_radius_km(
    radius_km: float | None,
    *,
    allow_zero: bool = False,
    max_km: float = 500.0,
    required: bool = False,
) -> float | None:
    """Validate an optional or required search radius in kilometers."""
    if radius_km is None:
        if required:
            raise ValueError("radius_km is required.")
        return None
    if isinstance(radius_km, bool):
        raise ValueError(f"radius_km must be a number, got boolean {radius_km!r}.")
    try:
        val = float(radius_km)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"radius_km must be a number, got {radius_km!r}.") from exc
    if not math.isfinite(val):
        raise ValueError(f"radius_km must be a finite number, got {radius_km!r}.")
    if allow_zero:
        if val < 0.0:
            raise ValueError(f"radius_km must be >= 0, got {val}.")
    elif val <= 0.0:
        raise ValueError(f"radius_km must be > 0, got {val}.")
    if val > max_km:
        raise ValueError(f"radius_km must be <= {max_km}, got {val}.")
    return val


def parse_date_rome(date_str: str | None, *, accept_compact_ymd: bool = False) -> date | None:
    """Parse ``YYYY-MM-DD``, ``DD/MM/YYYY``, or optionally ``YYYYMMDD`` into a ``date``."""
    if date_str is None:
        return None
    if not isinstance(date_str, str):
        raise ValueError(f"Invalid date value: {date_str!r}.")
    cleaned = date_str.strip()
    if not cleaned:
        return None

    year: int
    month: int
    day: int
    if match := _ISO_DATE_RE.fullmatch(cleaned):
        year, month, day = int(match.group(1)), int(match.group(2)), int(match.group(3))
    elif match := _IT_DATE_RE.fullmatch(cleaned):
        day, month, year = int(match.group(1)), int(match.group(2)), int(match.group(3))
    elif accept_compact_ymd and (match := _COMPACT_DATE_RE.fullmatch(cleaned)):
        year, month, day = int(match.group(1)), int(match.group(2)), int(match.group(3))
    else:
        expected = "YYYY-MM-DD, DD/MM/YYYY, or YYYYMMDD" if accept_compact_ymd else "YYYY-MM-DD or DD/MM/YYYY"
        raise ValueError(f"Invalid date format {date_str!r}. Expected {expected}.")

    if not (1900 <= year <= 9998):
        raise ValueError(f"Date year must be between 1900 and 9998, got {date_str!r}.")

    try:
        return date(year, month, day)
    except ValueError as exc:
        raise ValueError(f"Invalid calendar date {date_str!r}: {exc}") from exc


def parse_time_hms(time_str: str | None, *, allow_2400: bool = False) -> tuple[int, int, int] | None:
    """Parse ``H:MM``, ``HH:MM``, ``H:MM:SS``, or ``HH:MM:SS`` into ``(hour, minute, second)``."""
    if time_str is None:
        return None
    if not isinstance(time_str, str):
        raise ValueError(f"Invalid time value: {time_str!r}.")
    cleaned = time_str.strip()
    if not cleaned:
        return None

    match = _TIME_HMS_RE.fullmatch(cleaned)
    if match is None:
        raise ValueError(f"Invalid time format {time_str!r}. Expected HH:MM or HH:MM:SS.")

    hour = int(match.group(1))
    minute = int(match.group(2))
    second = int(match.group(3)) if match.group(3) is not None else 0

    if allow_2400 and hour == 24 and minute == 0 and second == 0:
        return (24, 0, 0)
    if not (0 <= hour <= 23 and 0 <= minute <= 59 and 0 <= second <= 59):
        raise ValueError(f"Invalid time value {time_str!r}.")
    return (hour, minute, second)


def parse_rome_datetime(
    date_str: str | None,
    time_str: str | None,
    *,
    now: datetime | None = None,
    accept_compact_ymd: bool = False,
) -> datetime:
    """Combine optional date and time strings into a timezone-aware ``Europe/Rome`` datetime."""
    if now is None:
        base = rome_now()
    elif now.tzinfo is not None:
        base = now.astimezone(ROME_TZ)
    else:
        base = now.replace(tzinfo=ROME_TZ)

    parsed_date = parse_date_rome(date_str, accept_compact_ymd=accept_compact_ymd)
    parsed_time = parse_time_hms(time_str)

    d = parsed_date if parsed_date is not None else base.date()
    h, m, s = parsed_time if parsed_time is not None else (base.hour, base.minute, base.second)
    fold = base.fold if (parsed_time is None and d == base.date()) else 0
    return datetime(d.year, d.month, d.day, h, m, s, tzinfo=ROME_TZ, fold=fold)


async def gather_catching_exceptions(*awaitables: Awaitable[Any]) -> list[Any]:
    """Run awaitables concurrently, returning values or ``Exception`` instances while re-raising ``BaseException``."""
    results = await asyncio.gather(*awaitables, return_exceptions=True)
    for item in results:
        if isinstance(item, BaseException) and not isinstance(item, Exception):
            raise item
    return list(results)


def strip_html(raw: str | None) -> str:
    """Strip HTML tags and decode entities once without double-unescaping."""
    if not raw:
        return ""
    parser = _HTMLStripper()
    parser.feed(raw)
    parser.close()
    return _WS_RE.sub(" ", "".join(parser.parts)).strip()


def format_error_dict(exc: Exception, *, default_source: str = "upstream") -> dict[str, Any]:
    """Format an exception into a uniform structured error payload."""
    if isinstance(exc, UpstreamError):
        return exc.to_dict()
    return {"error": str(exc), "source": default_source}


__all__ = [
    "clamp_int",
    "clamp_limit",
    "clean_str",
    "format_error_dict",
    "gather_catching_exceptions",
    "get_str_field",
    "parse_date_rome",
    "parse_rome_datetime",
    "parse_time_hms",
    "sanitize_coords",
    "strip_html",
    "to_bool",
    "to_float",
    "to_int",
    "validate_coords",
    "validate_radius_km",
]
