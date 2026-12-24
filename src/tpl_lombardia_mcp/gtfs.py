"""Lazy local GTFS static downloader, atomic SQLite indexer, and ephemeris engine."""

from __future__ import annotations

import asyncio
import contextlib
import csv
import io
import json
import lzma
import math
import os
import sqlite3
import struct
import threading
import uuid
import zipfile
import zlib
from collections.abc import AsyncGenerator, Generator, Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path, PurePosixPath
from typing import Any

from ._utils import (
    ROME_TZ,
    UpstreamError,
    clamp_limit,
    clean_str,
    fold_text,
    haversine_km,
    normalize_str_or_int,
    parse_date_rome,
    parse_time_hms,
    rome_now,
    sanitize_coords,
    to_int,
    validate_proximity,
)
from .config import GTFS_FEEDS, GtfsFeedSpec
from .http_client import HttpClient

_fcntl: Any
try:
    import fcntl as _fcntl
except ImportError:  # pragma: no cover - non-POSIX fallback
    _fcntl = None

_SCHEMA_VERSION = "3"
_SQLITE_INT64_MIN = -(1 << 63)
_SQLITE_INT64_MAX = (1 << 63) - 1

_STOPS_SELECT = (
    "SELECT stop_id, stop_code, stop_code_folded, stop_name, stop_name_folded, "
    "stop_lat, stop_lon, location_type, parent_station, platform_code "
    "FROM stops"
)
_STOPS_ORDER_BY = (
    "ORDER BY "
    "CASE WHEN COALESCE(location_type, 0) = 1 THEN 0 "
    "WHEN COALESCE(location_type, 0) = 0 THEN 1 ELSE 2 END ASC, "
    "(parent_station = '' OR parent_station IS NULL) DESC, stop_id ASC"
)

WHITELISTED_FILES: frozenset[str] = frozenset(
    {
        "agency.txt",
        "stops.txt",
        "routes.txt",
        "trips.txt",
        "stop_times.txt",
        "calendar.txt",
        "calendar_dates.txt",
        "feed_info.txt",
    }
)

_WEEKDAY_COLUMNS: tuple[str, ...] = (
    "monday",
    "tuesday",
    "wednesday",
    "thursday",
    "friday",
    "saturday",
    "sunday",
)

_ROUTE_TYPE_LABELS: dict[int, str] = {
    # Standard GTFS route_type values
    0: "tram",
    1: "metro",
    2: "rail",
    3: "bus",
    4: "ferry",
    5: "cable_tram",
    6: "aerial_lift",
    7: "funicular",
    11: "trolleybus",
    12: "monorail",
    # Extended GTFS route_type values (HVT / European / Italo)
    100: "rail",
    101: "high_speed_rail",
    102: "long_distance_rail",
    103: "inter_regional_rail",
    104: "car_transport_rail",
    105: "sleeper_rail",
    106: "regional_rail",
    107: "tourist_rail",
    108: "rail_shuttle",
    109: "suburban_rail",
    110: "replacement_rail",
    200: "coach",
    400: "urban_rail",
    401: "metro",
    402: "metro",
    403: "urban_rail",
    405: "monorail",
    700: "bus",
    701: "regional_bus",
    702: "express_bus",
    704: "local_bus",
    705: "night_bus",
    715: "demand_bus",
    800: "trolleybus",
    900: "tram",
    1000: "ferry",
    1100: "air",
    1200: "ferry",
    1300: "aerial_lift",
    1400: "funicular",
    1500: "taxi",
    1700: "misc",
}


def route_type_label(route_type: int | None) -> str:
    """Map standard (0..12) and extended (100..1700) GTFS route_type integers to readable labels."""
    if route_type is None:
        return "unknown"
    exact = _ROUTE_TYPE_LABELS.get(route_type)
    if exact is not None:
        return exact
    if 100 <= route_type < 200:
        return "rail"
    if 200 <= route_type < 300:
        return "coach"
    if 400 <= route_type < 500:
        return "urban_rail"
    if 700 <= route_type < 800:
        return "bus"
    if 800 <= route_type < 900:
        return "trolleybus"
    if 900 <= route_type < 1000:
        return "tram"
    if 1000 <= route_type < 1100 or 1200 <= route_type < 1300:
        return "ferry"
    if 1300 <= route_type < 1400:
        return "aerial_lift"
    if 1400 <= route_type < 1500:
        return "funicular"
    return "unknown"


def _to_sqlite_int(val: Any) -> int | None:
    """Coerce CSV integer values to signed 64-bit SQLite integers, discarding out-of-range values."""
    parsed = to_int(val)
    if parsed is None or not (_SQLITE_INT64_MIN <= parsed <= _SQLITE_INT64_MAX):
        return None
    return parsed


def parse_gtfs_time(raw: str | None) -> int | None:
    """Parse GTFS H:MM:SS / HH:MM:SS (including >=24:00:00, up to 999h) into integer seconds, or None."""
    if raw is None:
        return None
    text = raw.strip()
    if not text or not text.isascii():
        return None
    parts = text.split(":")
    if len(parts) != 3:
        return None
    try:
        hours = int(parts[0])
        minutes = int(parts[1])
        seconds = int(parts[2])
    except ValueError:
        return None
    if not (0 <= hours <= 999) or not (0 <= minutes < 60) or not (0 <= seconds < 60):
        return None
    return hours * 3600 + minutes * 60 + seconds


def format_gtfs_seconds(sec: int | None) -> str | None:
    """Format GTFS integer seconds back to HH:MM:SS (preserving hours >= 24)."""
    if sec is None:
        return None
    hours, rem = divmod(sec, 3600)
    minutes, seconds = divmod(rem, 60)
    return f"{hours:02d}:{minutes:02d}:{seconds:02d}"


def _format_hhmm(sec: int) -> str:
    hours, rem = divmod(sec, 3600)
    minutes = rem // 60
    return f"{hours:02d}:{minutes:02d}"


def _format_ymd(d: date) -> str:
    return f"{d.year:04d}{d.month:02d}{d.day:02d}"


def _format_gtfs_date(raw: str | None) -> str | None:
    """Format a GTFS YYYYMMDD date string as ISO YYYY-MM-DD, returning None when blank."""
    if not raw:
        return None
    if len(raw) == 8 and raw.isascii() and raw.isdigit():
        return f"{raw[:4]}-{raw[4:6]}-{raw[6:8]}"
    return raw


def _sanitize_header_value(value: str | None) -> str | None:
    """Strip an HTTP header value, dropping empty strings or values with non-ASCII/control chars (except HTAB)."""
    if not isinstance(value, str):
        return None
    cleaned = value.strip()
    if not cleaned:
        return None
    if any(ord(ch) >= 127 or (ord(ch) < 32 and ch != "\t") for ch in cleaned):
        return None
    return cleaned


class _BuildCancelled(Exception):
    """Internal sentinel raised when a background GTFS SQLite build is cancelled."""


def _check_cancelled(cancel_event: threading.Event | None) -> None:
    if cancel_event is not None and cancel_event.is_set():
        raise _BuildCancelled()


def _is_valid_ymd(raw: str) -> bool:
    if len(raw) != 8 or not (raw.isascii() and raw.isdigit()):
        return False
    try:
        date(int(raw[:4]), int(raw[4:6]), int(raw[6:8]))
    except ValueError:
        return False
    return True


def _escape_like(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _col(row: dict[str, Any], name: str) -> str:
    return clean_str(row.get(name)) or ""


def _location_type_rank(location_type: int | None) -> int:
    """Rank GTFS location_type: hub (1) > stop/platform (0/NULL) > entrance/node (2/3/4)."""
    lt = 0 if location_type is None else int(location_type)
    if lt == 1:
        return 0
    if lt == 0:
        return 1
    return 2


def _service_day_anchor_utc(service_date: date) -> datetime:
    """Return the GTFS service-day anchor (local noon minus 12h) in UTC."""
    noon = datetime(service_date.year, service_date.month, service_date.day, 12, 0, tzinfo=ROME_TZ)
    return noon.astimezone(UTC) - timedelta(hours=12)


def _wall_clock_from_anchor(anchor_utc: datetime, sec: int) -> datetime:
    """Convert GTFS (service-day UTC anchor, seconds since noon-minus-12h) to Europe/Rome wall-clock datetime."""
    return (anchor_utc + timedelta(seconds=sec)).astimezone(ROME_TZ)


def _wall_clock_dt(service_date: date, sec: int) -> datetime:
    """Convert GTFS (service_date, seconds since noon-minus-12h) to Europe/Rome wall-clock datetime."""
    return _wall_clock_from_anchor(_service_day_anchor_utc(service_date), sec)


def _wall_time_utc(base_date: date, sec: int, *, fold: int) -> datetime:
    """Convert a Europe/Rome wall-clock time (0..86400s) on base_date to UTC with explicit DST fold."""
    if sec == 86400:
        dt_date = base_date + timedelta(days=1)
        hours = minutes = seconds = 0
    else:
        dt_date = base_date
        hours, rem = divmod(sec, 3600)
        minutes, seconds = divmod(rem, 60)
    utc_0 = datetime(
        dt_date.year,
        dt_date.month,
        dt_date.day,
        hours,
        minutes,
        seconds,
        tzinfo=ROME_TZ,
        fold=0,
    ).astimezone(UTC)
    utc_1 = datetime(
        dt_date.year,
        dt_date.month,
        dt_date.day,
        hours,
        minutes,
        seconds,
        tzinfo=ROME_TZ,
        fold=1,
    ).astimezone(UTC)
    if utc_0 > utc_1:
        # Nonexistent local wall-clock time inside a DST spring-forward gap:
        # binary-search the exact UTC transition instant where the local offset changes.
        lo = 0
        hi = int((utc_0 - utc_1).total_seconds())
        pre_offset = utc_1.astimezone(ROME_TZ).utcoffset()
        while lo < hi:
            mid = (lo + hi) // 2
            candidate = utc_1 + timedelta(seconds=mid)
            if candidate.astimezone(ROME_TZ).utcoffset() == pre_offset:
                lo = mid + 1
            else:
                hi = mid
        utc_trans = utc_1 + timedelta(seconds=lo)
        return utc_trans if fold == 0 else utc_trans - timedelta(seconds=1)
    return utc_0 if fold == 0 else utc_1


def _unlink_quietly(path: Path) -> None:
    with contextlib.suppress(OSError):
        path.unlink(missing_ok=True)


def _meta_sidecar_path(db_path: Path) -> Path:
    return db_path.with_name(f"{db_path.name}.meta.json")


def _lock_path(db_path: Path) -> Path:
    return db_path.with_name(f"{db_path.name}.lock")


def _open_lock_file(lock_path: Path) -> io.BufferedRandom:
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    return lock_path.open("a+b")


def _try_flock_nb(fh: io.BufferedRandom) -> bool:
    """Attempt a non-blocking exclusive flock; returns False when currently held by another holder."""
    if _fcntl is None:
        return True
    try:
        _fcntl.flock(fh.fileno(), _fcntl.LOCK_EX | _fcntl.LOCK_NB)
    except BlockingIOError:
        return False
    return True


def _release_file_lock(fh: io.BufferedRandom | None, *, unlock: bool = True) -> None:
    if fh is None:
        return
    try:
        if unlock and _fcntl is not None:
            with contextlib.suppress(OSError):
                _fcntl.flock(fh.fileno(), _fcntl.LOCK_UN)
    finally:
        with contextlib.suppress(OSError):
            fh.close()


def _geo_bounding_box(
    lat: float,
    lon: float,
    radius_km: float,
) -> tuple[float, float, tuple[float, float] | None]:
    """Compute an exact spherical lat/lon bounding box; returns None for lon bounds near poles/antimeridian."""
    r = radius_km / 6371.0088
    lat_delta = math.degrees(r) + 1e-6
    sin_r = math.sin(r)
    cos_lat = math.cos(math.radians(lat))
    lon_bounds: tuple[float, float] | None = None
    if cos_lat > 1e-12 and sin_r < cos_lat:
        lon_delta = math.degrees(math.asin(sin_r / cos_lat)) + 1e-6
        if lon - lon_delta > -180.0 and lon + lon_delta < 180.0:
            lon_bounds = (lon - lon_delta, lon + lon_delta)
    return (lat - lat_delta, lat + lat_delta, lon_bounds)


def _compute_ephemeris_window(
    target_date: date,
    now: datetime,
    start_time: str | None,
    end_time: str | None,
) -> tuple[datetime, datetime, str, str, bool]:
    """Compute UTC window bounds and display metadata honoring DST transitions and fold."""
    parsed_start = parse_time_hms(start_time, allow_2400=True)
    if parsed_start is not None:
        start_sec = parsed_start[0] * 3600 + parsed_start[1] * 60 + parsed_start[2]
        start_fold = 0
    else:
        start_sec = now.hour * 3600 + now.minute * 60
        start_fold = now.fold if target_date == now.date() else 0

    win_start_utc = _wall_time_utc(target_date, start_sec, fold=start_fold)
    start_hhmm = _format_hhmm(start_sec)

    parsed_end = parse_time_hms(end_time, allow_2400=True)
    if parsed_end is not None:
        end_sec = parsed_end[0] * 3600 + parsed_end[1] * 60 + parsed_end[2]
        cross_midnight = end_sec < start_sec
        end_base_date = (target_date + timedelta(days=1)) if cross_midnight else target_date
        win_end_utc = _wall_time_utc(end_base_date, end_sec, fold=1)
        end_hhmm = _format_hhmm(end_sec)
    else:
        win_end_utc = win_start_utc + timedelta(hours=2)
        win_end_rome = win_end_utc.astimezone(ROME_TZ)
        cross_midnight = win_end_rome.date() > target_date
        end_hhmm = f"{win_end_rome.hour:02d}:{win_end_rome.minute:02d}"

    return win_start_utc, win_end_utc, start_hhmm, end_hhmm, cross_midnight


def _compute_service_slices(
    target_date: date,
    win_start_utc: datetime,
    win_end_utc: datetime,
) -> list[tuple[date, int, int]]:
    """Compute DST-aware (service_date, min_sec, max_sec) slices overlapping [win_start_utc, win_end_utc]."""
    d_prev = target_date - timedelta(days=1)
    d_next = target_date + timedelta(days=1)
    slices: list[tuple[date, int, int]] = []
    for svc_date in (d_prev, target_date, d_next):
        anchor = _service_day_anchor_utc(svc_date)
        min_sec = max(0, math.ceil((win_start_utc - anchor).total_seconds()))
        max_sec = math.floor((win_end_utc - anchor).total_seconds())
        if max_sec >= min_sec:
            slices.append((svc_date, min_sec, max_sec))
    return slices


class _BoundedZipMemberStream(io.RawIOBase):
    """Stream wrapper enforcing strict per-member and total decompressed byte limits."""

    def __init__(
        self,
        raw: Any,
        *,
        max_bytes: int,
        total_counter: list[int],
        source: str,
        member_name: str,
        cancel_event: threading.Event | None = None,
    ) -> None:
        self._raw = raw
        self._max_bytes = max_bytes
        self._total_counter = total_counter
        self._member_bytes = 0
        self._source = source
        self._member_name = member_name
        self._cancel_event = cancel_event

    def readable(self) -> bool:
        return True

    def readinto(self, b: Any) -> int:
        _check_cancelled(self._cancel_event)
        chunk = self._raw.read(len(b))
        n = len(chunk)
        if n == 0:
            return 0
        self._member_bytes += n
        self._total_counter[0] += n
        if self._member_bytes > self._max_bytes or self._total_counter[0] > self._max_bytes:
            raise UpstreamError(
                source=self._source,
                message=(
                    f"Decompressed GTFS payload exceeded maximum allowed size ({self._max_bytes} bytes) "
                    f"while reading {self._member_name}."
                ),
            )
        b[:n] = chunk
        return n

    def close(self) -> None:
        try:
            self._raw.close()
        finally:
            super().close()


def _select_whitelisted_members(zf: zipfile.ZipFile) -> dict[str, zipfile.ZipInfo]:
    """Select whitelisted GTFS .txt members from a ZIP archive, ignoring shapes.txt and unsafe paths."""
    selected: dict[str, tuple[tuple[int, int], zipfile.ZipInfo]] = {}
    for info in zf.infolist():
        if info.is_dir():
            continue
        raw_name = info.filename.replace("\\", "/")
        if raw_name.startswith("/"):
            continue
        parts = tuple(p for p in PurePosixPath(raw_name).parts if p not in ("", "."))
        if not parts or any(p == ".." for p in parts):
            continue
        if parts[0].upper() == "__MACOSX" or parts[-1].startswith("._"):
            continue
        # Only accept root-level files (depth 1) or single-subdirectory packaged files (depth 2)
        if len(parts) > 2:
            continue
        raw_basename = parts[-1]
        basename = raw_basename.lower()
        if basename not in WHITELISTED_FILES:
            continue
        # Prefer shallower depth first, then exact lowercase filename
        rank = (len(parts), 0 if raw_basename == basename else 1)
        existing = selected.get(basename)
        if existing is None or rank < existing[0]:
            selected[basename] = (rank, info)
    return {name: pair[1] for name, pair in selected.items()}


@contextlib.contextmanager
def _open_csv_member(
    zf: zipfile.ZipFile,
    info: zipfile.ZipInfo,
    *,
    max_bytes: int,
    total_counter: list[int],
    source: str,
    cancel_event: threading.Event | None = None,
) -> Generator[csv.DictReader[str], None, None]:
    _check_cancelled(cancel_event)
    raw_stream = zf.open(info, "r")
    text_stream: io.TextIOWrapper | None = None
    try:
        bounded = _BoundedZipMemberStream(
            raw_stream,
            max_bytes=max_bytes,
            total_counter=total_counter,
            source=source,
            member_name=info.filename,
            cancel_event=cancel_event,
        )
        buffered = io.BufferedReader(bounded)
        text_stream = io.TextIOWrapper(buffered, encoding="utf-8-sig", errors="replace", newline="")
        reader: csv.DictReader[str] = csv.DictReader(text_stream, restval="")
        if reader.fieldnames is not None:
            reader.fieldnames = [name.strip() for name in reader.fieldnames]
        yield reader
    finally:
        if text_stream is not None:
            text_stream.close()
        else:
            raw_stream.close()


@contextlib.contextmanager
def _readonly_query_db(
    db_path: Path,
    *,
    source: str = "gtfs",
) -> Generator[sqlite3.Connection, None, None]:
    """Open a local GTFS SQLite cache read-only, wrapping SQLite/OS errors as UpstreamError."""
    conn: sqlite3.Connection | None = None
    try:
        conn = _open_sqlite(db_path, readonly=True)
        conn.row_factory = sqlite3.Row
        yield conn
    except (sqlite3.Error, OSError) as exc:
        raise UpstreamError(
            source=source,
            message=f"Failed to query local GTFS SQLite cache ({db_path.name}): {exc}",
            hint="Retry with refresh=True to rebuild the local GTFS cache.",
        ) from exc
    finally:
        if conn is not None:
            with contextlib.suppress(sqlite3.Error):
                conn.close()


def _open_sqlite(path: Path, *, readonly: bool = False) -> sqlite3.Connection:
    if readonly:
        conn = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True, timeout=5.0)
    else:
        conn = sqlite3.connect(str(path), timeout=5.0)
    try:
        conn.execute("PRAGMA busy_timeout=5000")
        if readonly:
            conn.execute("PRAGMA query_only=ON")
        else:
            conn.execute("PRAGMA journal_mode=DELETE")
    except Exception:
        with contextlib.suppress(sqlite3.Error):
            conn.close()
        raise
    return conn


def _init_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE meta (
            key TEXT PRIMARY KEY,
            value TEXT
        );
        CREATE TABLE stops (
            stop_id TEXT PRIMARY KEY,
            stop_code TEXT,
            stop_code_folded TEXT,
            stop_name TEXT,
            stop_name_folded TEXT,
            stop_lat REAL,
            stop_lon REAL,
            location_type INTEGER,
            parent_station TEXT,
            platform_code TEXT
        );
        CREATE TABLE routes (
            route_id TEXT PRIMARY KEY,
            route_id_folded TEXT NOT NULL DEFAULT '',
            agency_id TEXT,
            route_short_name TEXT,
            route_short_name_folded TEXT,
            route_long_name TEXT,
            route_long_name_folded TEXT,
            route_type INTEGER,
            route_color TEXT
        );
        CREATE TABLE trips (
            trip_id TEXT PRIMARY KEY,
            route_id TEXT,
            service_id TEXT,
            trip_headsign TEXT,
            trip_short_name TEXT,
            direction_id INTEGER,
            max_stop_seq INTEGER,
            stop_count INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE stop_times (
            trip_id TEXT,
            stop_sequence INTEGER,
            stop_id TEXT,
            arrival_sec INTEGER,
            departure_sec INTEGER,
            stop_headsign TEXT,
            pickup_type INTEGER,
            drop_off_type INTEGER
        );
        CREATE TABLE calendar (
            service_id TEXT PRIMARY KEY,
            monday INTEGER,
            tuesday INTEGER,
            wednesday INTEGER,
            thursday INTEGER,
            friday INTEGER,
            saturday INTEGER,
            sunday INTEGER,
            start_date TEXT,
            end_date TEXT
        );
        CREATE TABLE calendar_dates (
            service_id TEXT,
            date TEXT,
            exception_type INTEGER
        );
        """
    )


def _create_indexes(conn: sqlite3.Connection) -> None:
    """Create only targeted GTFS indexes actually used by queries."""
    conn.executescript(
        """
        CREATE INDEX idx_stops_name_folded ON stops(stop_name_folded);
        CREATE INDEX idx_stops_code_folded ON stops(stop_code_folded);
        CREATE INDEX idx_stops_parent ON stops(parent_station);
        CREATE INDEX idx_routes_short_name_folded ON routes(route_short_name_folded);
        CREATE INDEX idx_routes_id_folded ON routes(route_id_folded);
        CREATE INDEX idx_calendar_dates_date ON calendar_dates(date);
        CREATE INDEX idx_stop_times_stop_dep ON stop_times(stop_id, departure_sec);
        """
    )


def _insert_batched(
    conn: sqlite3.Connection,
    sql: str,
    rows_iter: Any,
    batch_size: int,
    *,
    cancel_event: threading.Event | None = None,
) -> int:
    batch: list[tuple[Any, ...]] = []
    count = 0
    for row in rows_iter:
        batch.append(row)
        count += 1
        if len(batch) >= batch_size:
            _check_cancelled(cancel_event)
            conn.executemany(sql, batch)
            batch.clear()
    if batch:
        _check_cancelled(cancel_event)
        conn.executemany(sql, batch)
    return count


def _validate_declared_sizes(
    members: dict[str, zipfile.ZipInfo],
    max_uncompressed: int,
    source: str,
) -> None:
    declared_total = 0
    for name, info in members.items():
        if info.file_size > max_uncompressed:
            raise UpstreamError(
                source=source,
                message=(
                    f"GTFS member {name} declared uncompressed size ({info.file_size} bytes) "
                    f"exceeds limit ({max_uncompressed} bytes)."
                ),
            )
        declared_total += info.file_size
        if declared_total > max_uncompressed:
            raise UpstreamError(
                source=source,
                message=(
                    f"GTFS archive declared total uncompressed size ({declared_total} bytes) "
                    f"exceeds limit ({max_uncompressed} bytes)."
                ),
            )


def _load_agencies(reader: csv.DictReader[str]) -> list[dict[str, str]]:
    agencies: list[dict[str, str]] = []
    for row in reader:
        a_name = _col(row, "agency_name")
        if a_name:
            agencies.append({"id": _col(row, "agency_id"), "name": a_name})
    return agencies


def _load_stops(
    conn: sqlite3.Connection,
    reader: csv.DictReader[str],
    batch_size: int,
    *,
    cancel_event: threading.Event | None = None,
) -> None:
    def _rows() -> Iterator[tuple[Any, ...]]:
        for row in reader:
            stop_id = _col(row, "stop_id")
            if not stop_id:
                continue
            stop_code = _col(row, "stop_code")
            stop_name = _col(row, "stop_name")
            stop_lat, stop_lon = sanitize_coords(row.get("stop_lat"), row.get("stop_lon"))
            loc_type = _to_sqlite_int(_col(row, "location_type"))
            yield (
                stop_id,
                stop_code,
                fold_text(stop_code),
                stop_name,
                fold_text(stop_name),
                stop_lat,
                stop_lon,
                loc_type if loc_type is not None else 0,
                _col(row, "parent_station"),
                _col(row, "platform_code"),
            )

    _insert_batched(
        conn,
        "INSERT OR REPLACE INTO stops ("
        "stop_id, stop_code, stop_code_folded, stop_name, stop_name_folded, "
        "stop_lat, stop_lon, location_type, parent_station, platform_code"
        ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        _rows(),
        batch_size,
        cancel_event=cancel_event,
    )


def _load_routes(
    conn: sqlite3.Connection,
    reader: csv.DictReader[str],
    batch_size: int,
    *,
    cancel_event: threading.Event | None = None,
) -> None:
    def _rows() -> Iterator[tuple[Any, ...]]:
        for row in reader:
            route_id = _col(row, "route_id")
            if not route_id:
                continue
            short_name = _col(row, "route_short_name")
            long_name = _col(row, "route_long_name")
            yield (
                route_id,
                fold_text(route_id),
                _col(row, "agency_id"),
                short_name,
                fold_text(short_name),
                long_name,
                fold_text(long_name),
                _to_sqlite_int(_col(row, "route_type")),
                _col(row, "route_color"),
            )

    _insert_batched(
        conn,
        "INSERT OR REPLACE INTO routes ("
        "route_id, route_id_folded, agency_id, route_short_name, route_short_name_folded, "
        "route_long_name, route_long_name_folded, route_type, route_color"
        ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        _rows(),
        batch_size,
        cancel_event=cancel_event,
    )


def _load_trips(
    conn: sqlite3.Connection,
    reader: csv.DictReader[str],
    batch_size: int,
    *,
    cancel_event: threading.Event | None = None,
) -> None:
    def _rows() -> Iterator[tuple[Any, ...]]:
        for row in reader:
            trip_id = _col(row, "trip_id")
            if not trip_id:
                continue
            yield (
                trip_id,
                _col(row, "route_id"),
                _col(row, "service_id"),
                _col(row, "trip_headsign"),
                _col(row, "trip_short_name"),
                _to_sqlite_int(_col(row, "direction_id")),
            )

    _insert_batched(
        conn,
        "INSERT OR REPLACE INTO trips ("
        "trip_id, route_id, service_id, trip_headsign, trip_short_name, direction_id"
        ") VALUES (?, ?, ?, ?, ?, ?)",
        _rows(),
        batch_size,
        cancel_event=cancel_event,
    )


def _load_stop_times(
    conn: sqlite3.Connection,
    reader: csv.DictReader[str],
    batch_size: int,
    *,
    cancel_event: threading.Event | None = None,
) -> int:
    # Per trip_id: [min_seq, max_seq, max_seq_count, total_count]
    trip_stats: dict[str, list[int]] = {}

    def _rows() -> Iterator[tuple[Any, ...]]:
        for row in reader:
            trip_id = _col(row, "trip_id")
            stop_id = _col(row, "stop_id")
            if not trip_id or not stop_id:
                continue
            seq_val = _to_sqlite_int(_col(row, "stop_sequence"))
            stop_seq = seq_val if seq_val is not None else 0
            stats = trip_stats.get(trip_id)
            if stats is None:
                trip_stats[trip_id] = [stop_seq, stop_seq, 1, 1]
            else:
                if stop_seq < stats[0]:
                    stats[0] = stop_seq
                if stop_seq > stats[1]:
                    stats[1] = stop_seq
                    stats[2] = 1
                elif stop_seq == stats[1]:
                    stats[2] += 1
                stats[3] += 1
            yield (
                trip_id,
                stop_seq,
                stop_id,
                parse_gtfs_time(_col(row, "arrival_time")),
                parse_gtfs_time(_col(row, "departure_time")),
                _col(row, "stop_headsign"),
                _to_sqlite_int(_col(row, "pickup_type")),
                _to_sqlite_int(_col(row, "drop_off_type")),
            )

    count = _insert_batched(
        conn,
        "INSERT INTO stop_times ("
        "trip_id, stop_sequence, stop_id, arrival_sec, departure_sec, "
        "stop_headsign, pickup_type, drop_off_type"
        ") VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        _rows(),
        batch_size,
        cancel_event=cancel_event,
    )
    if trip_stats:
        _check_cancelled(cancel_event)
        conn.executemany(
            "UPDATE trips SET max_stop_seq = ?, stop_count = ? WHERE trip_id = ?",
            (
                (None if (stats[0] == stats[1] or stats[2] > 1) else stats[1], stats[3], trip_id)
                for trip_id, stats in trip_stats.items()
            ),
        )
    return count


def _load_calendar(
    conn: sqlite3.Connection,
    reader: csv.DictReader[str],
    batch_size: int,
    *,
    cancel_event: threading.Event | None = None,
) -> tuple[str | None, str | None]:
    min_date: str | None = None
    max_date: str | None = None

    def _rows() -> Iterator[tuple[Any, ...]]:
        nonlocal min_date, max_date
        for row in reader:
            service_id = _col(row, "service_id")
            if not service_id:
                continue
            start_d = _col(row, "start_date")
            end_d = _col(row, "end_date")
            if not (_is_valid_ymd(start_d) and _is_valid_ymd(end_d) and start_d <= end_d):
                continue
            days = [_to_sqlite_int(_col(row, col)) or 0 for col in _WEEKDAY_COLUMNS]
            if any(days):
                if min_date is None or start_d < min_date:
                    min_date = start_d
                if max_date is None or end_d > max_date:
                    max_date = end_d
            yield (service_id, *days, start_d, end_d)

    _insert_batched(
        conn,
        "INSERT OR REPLACE INTO calendar ("
        "service_id, monday, tuesday, wednesday, thursday, friday, saturday, sunday, "
        "start_date, end_date"
        ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        _rows(),
        batch_size,
        cancel_event=cancel_event,
    )
    return min_date, max_date


def _load_calendar_dates(
    conn: sqlite3.Connection,
    reader: csv.DictReader[str],
    batch_size: int,
    *,
    cancel_event: threading.Event | None = None,
) -> tuple[str | None, str | None]:
    min_date: str | None = None
    max_date: str | None = None

    def _rows() -> Iterator[tuple[Any, ...]]:
        nonlocal min_date, max_date
        for row in reader:
            service_id = _col(row, "service_id")
            dt_str = _col(row, "date")
            exc_type = _to_sqlite_int(_col(row, "exception_type"))
            if not service_id or not dt_str or exc_type is None:
                continue
            if exc_type == 1 and _is_valid_ymd(dt_str):
                if min_date is None or dt_str < min_date:
                    min_date = dt_str
                if max_date is None or dt_str > max_date:
                    max_date = dt_str
            yield (service_id, dt_str, exc_type)

    _insert_batched(
        conn,
        "INSERT INTO calendar_dates (service_id, date, exception_type) VALUES (?, ?, ?)",
        _rows(),
        batch_size,
        cancel_event=cancel_event,
    )
    return min_date, max_date


def _load_feed_info(reader: csv.DictReader[str]) -> dict[str, str]:
    for row in reader:
        return {
            "feed_publisher_name": _col(row, "feed_publisher_name"),
            "feed_start_date": _col(row, "feed_start_date"),
            "feed_end_date": _col(row, "feed_end_date"),
            "feed_version": _col(row, "feed_version"),
        }
    return {}


def _merge_date_bounds(*bounds: tuple[str | None, str | None]) -> tuple[str | None, str | None]:
    min_date: str | None = None
    max_date: str | None = None
    for b_min, b_max in bounds:
        if b_min is not None and (min_date is None or b_min < min_date):
            min_date = b_min
        if b_max is not None and (max_date is None or b_max > max_date):
            max_date = b_max
    return min_date, max_date


def _resolve_feed_date_bounds(
    cal_bounds: tuple[str | None, str | None],
    cal_date_bounds: tuple[str | None, str | None],
    feed_info_row: dict[str, str],
) -> tuple[str | None, str | None]:
    min_date, max_date = _merge_date_bounds(cal_bounds, cal_date_bounds)
    # Fallback to feed_info dates only if neither calendar nor calendar_dates yielded bounds
    if min_date is None and _is_valid_ymd(feed_info_row.get("feed_start_date", "")):
        min_date = feed_info_row["feed_start_date"]
    if max_date is None and _is_valid_ymd(feed_info_row.get("feed_end_date", "")):
        max_date = feed_info_row["feed_end_date"]
    return min_date, max_date


def _build_conditional_headers(
    busone_hdrs: dict[str, str],
    compatible_meta: dict[str, str] | None,
) -> dict[str, str]:
    req_headers = dict(busone_hdrs)
    if compatible_meta is not None:
        clean_etag = _sanitize_header_value(compatible_meta.get("etag"))
        clean_last_modified = _sanitize_header_value(compatible_meta.get("last_modified"))
        if clean_etag is not None:
            req_headers["If-None-Match"] = clean_etag
        if clean_last_modified is not None:
            req_headers["If-Modified-Since"] = clean_last_modified
    return req_headers


class GtfsEngine:
    """Lazy on-demand GTFS static downloader, SQLite indexer, and calendar/ephemeris query engine."""

    MAX_COMPRESSED_BYTES: int = 150_000_000
    MAX_UNCOMPRESSED_BYTES: int = 1_500_000_000
    SQLITE_BATCH_SIZE: int = 5_000

    def __init__(self, http: HttpClient) -> None:
        self._http = http
        self._locks: dict[str, asyncio.Lock] = {}

    def _get_lock(self, feed_id: str) -> asyncio.Lock:
        lock = self._locks.get(feed_id)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[feed_id] = lock
        return lock

    def _db_path(self, feed_id: str) -> Path:
        return self._http.config.cache_dir / f"{feed_id}.sqlite"

    def _get_spec(self, feed_id: str) -> GtfsFeedSpec:
        normalized = (clean_str(feed_id) or "").lower()
        spec = GTFS_FEEDS.get(normalized)
        if spec is None:
            available = ", ".join(sorted(GTFS_FEEDS))
            raise ValueError(f"Unknown GTFS feed_id: {feed_id!r}. Available GTFS feeds: {available}.")
        return spec

    @staticmethod
    def _read_meta_sidecar(db_path: Path) -> dict[str, str] | None:
        sidecar_path = _meta_sidecar_path(db_path)
        try:
            if not sidecar_path.exists():
                return None
            raw = json.loads(sidecar_path.read_text(encoding="utf-8"))
        except (OSError, ValueError, TypeError):
            return None
        if not isinstance(raw, dict):
            return None
        return {k: v for k, v in raw.items() if isinstance(k, str) and isinstance(v, str)}

    def _read_meta(self, db_path: Path) -> dict[str, str] | None:
        try:
            if not db_path.exists():
                return None
            conn = _open_sqlite(db_path, readonly=True)
        except (sqlite3.Error, OSError):
            return None
        try:
            rows = conn.execute("SELECT key, value FROM meta").fetchall()
            if not rows:
                return None
            db_meta = {str(k): ("" if v is None else str(v)) for k, v in rows}
        except (sqlite3.Error, OSError):
            return None
        finally:
            with contextlib.suppress(sqlite3.Error):
                conn.close()

        sidecar = self._read_meta_sidecar(db_path)
        db_downloaded_at = db_meta.get("downloaded_at")
        db_schema_version = db_meta.get("schema_version")
        if (
            sidecar is not None
            and db_downloaded_at is not None
            and db_schema_version is not None
            and sidecar.get("downloaded_at") == db_downloaded_at
            and sidecar.get("schema_version") == db_schema_version
        ):
            for key in ("checked_at", "etag", "last_modified"):
                if key in sidecar:
                    db_meta[key] = sidecar[key]
        return db_meta

    def _load_compatible_meta(self, db_path: Path) -> dict[str, str] | None:
        meta = self._read_meta(db_path)
        if meta is not None and meta.get("schema_version") == _SCHEMA_VERSION:
            return meta
        return None

    def _is_fresh(self, meta: dict[str, str]) -> bool:
        if meta.get("schema_version") != _SCHEMA_VERSION:
            return False
        ttl_hours = self._http.config.gtfs_ttl_hours
        if not math.isfinite(ttl_hours) or ttl_hours <= 0:
            return False
        raw_checked = meta.get("checked_at", "").strip()
        if not raw_checked:
            return False
        try:
            checked_dt = datetime.fromisoformat(raw_checked)
        except ValueError:
            return False
        if checked_dt.tzinfo is None:
            checked_dt = checked_dt.replace(tzinfo=UTC)
        age = datetime.now(UTC) - checked_dt.astimezone(UTC)
        return age.total_seconds() <= ttl_hours * 3600.0

    def _format_feed_status(self, spec: GtfsFeedSpec, meta: dict[str, str] | None) -> dict[str, Any]:
        payload = spec.to_dict()
        enabled = not spec.requires_busone or self._http.config.enable_busone
        cached = meta is not None
        payload.update(
            {
                "enabled": enabled,
                "cached": cached,
                "checked_at": (meta.get("checked_at") or None) if meta else None,
                "downloaded_at": (meta.get("downloaded_at") or None) if meta else None,
                "min_date": _format_gtfs_date(meta.get("min_date")) if meta else None,
                "max_date": _format_gtfs_date(meta.get("max_date")) if meta else None,
                "routes_count": to_int(meta.get("routes_count")) if meta else None,
                "stops_count": to_int(meta.get("stops_count")) if meta else None,
                "trips_count": to_int(meta.get("trips_count")) if meta else None,
            }
        )
        return payload

    def list_feeds_status(self, include_cache_status: bool = True) -> list[dict[str, Any]]:
        """Return metadata and optional local SQLite cache status for all configured GTFS feeds."""
        if not include_cache_status:
            return [
                {
                    **spec.to_dict(),
                    "enabled": (not spec.requires_busone) or self._http.config.enable_busone,
                }
                for spec in GTFS_FEEDS.values()
            ]
        statuses: list[dict[str, Any]] = []
        for spec in GTFS_FEEDS.values():
            meta = self._read_meta(self._db_path(spec.feed_id))
            statuses.append(self._format_feed_status(spec, meta))
        return statuses

    @staticmethod
    def _write_meta_sidecar(db_path: Path, meta: dict[str, str], *, source: str = "gtfs") -> Path:
        sidecar_path = _meta_sidecar_path(db_path)
        tmp_path = db_path.parent / f"{db_path.name}.{os.getpid()}.{uuid.uuid4().hex}.meta.tmp"
        payload = {
            "checked_at": meta.get("checked_at", ""),
            "etag": meta.get("etag", ""),
            "last_modified": meta.get("last_modified", ""),
            "downloaded_at": meta.get("downloaded_at", ""),
            "schema_version": meta.get("schema_version", ""),
        }
        try:
            sidecar_path.parent.mkdir(parents=True, exist_ok=True)
            with tmp_path.open("w", encoding="utf-8") as fh:
                json.dump(payload, fh, ensure_ascii=False)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_path, sidecar_path)
            return sidecar_path
        except OSError as exc:
            raise UpstreamError(
                source=source,
                message=f"Failed to update local GTFS metadata sidecar ({sidecar_path.name}): {exc}",
            ) from exc
        finally:
            _unlink_quietly(tmp_path)

    def _record_not_modified(
        self,
        db_path: Path,
        base_meta: dict[str, str],
        etag: str | None,
        last_modified: str | None,
        *,
        source: str = "gtfs",
    ) -> dict[str, str]:
        updated = dict(base_meta)
        updated["checked_at"] = datetime.now(UTC).isoformat()
        clean_etag = _sanitize_header_value(etag)
        clean_last_modified = _sanitize_header_value(last_modified)
        updated["etag"] = clean_etag if clean_etag is not None else (_sanitize_header_value(updated.get("etag")) or "")
        updated["last_modified"] = (
            clean_last_modified
            if clean_last_modified is not None
            else (_sanitize_header_value(updated.get("last_modified")) or "")
        )
        self._write_meta_sidecar(db_path, updated, source=source)
        return updated

    @contextlib.asynccontextmanager
    async def _feed_file_lock(self, db_path: Path, *, source: str) -> AsyncGenerator[None, None]:
        lock_path = _lock_path(db_path)
        fh: io.BufferedRandom | None = None
        locked = False
        open_task: asyncio.Task[io.BufferedRandom] | None = None
        try:
            open_task = asyncio.create_task(asyncio.to_thread(_open_lock_file, lock_path))
            fh = await asyncio.shield(open_task)
            while not _try_flock_nb(fh):  # noqa: ASYNC110 - cross-process flock cannot use in-process Event
                await asyncio.sleep(0.02)
            locked = True
        except OSError as exc:
            _release_file_lock(fh, unlock=locked)
            raise UpstreamError(
                source=source,
                message=f"Failed to acquire GTFS cache lock ({lock_path.name}): {exc}",
            ) from exc
        except BaseException:
            if fh is None and open_task is not None:
                with contextlib.suppress(BaseException):
                    fh = await open_task
            _release_file_lock(fh, unlock=locked)
            raise
        try:
            yield
        finally:
            _release_file_lock(fh, unlock=True)

    def _populate_sqlite_from_zip(
        self,
        conn: sqlite3.Connection,
        zf: zipfile.ZipFile,
        members: dict[str, zipfile.ZipInfo],
        *,
        source: str,
        cancel_event: threading.Event | None,
    ) -> tuple[list[dict[str, str]], int, str | None, str | None, dict[str, str]]:
        max_uncompressed = self.MAX_UNCOMPRESSED_BYTES
        batch_size = self.SQLITE_BATCH_SIZE
        total_decompressed = [0]

        def _open(member_name: str) -> contextlib.AbstractContextManager[csv.DictReader[str]]:
            return _open_csv_member(
                zf,
                members[member_name],
                max_bytes=max_uncompressed,
                total_counter=total_decompressed,
                source=source,
                cancel_event=cancel_event,
            )

        agencies_summary: list[dict[str, str]] = []
        if "agency.txt" in members:
            with _open("agency.txt") as reader:
                agencies_summary = _load_agencies(reader)

        with _open("stops.txt") as reader:
            _load_stops(conn, reader, batch_size, cancel_event=cancel_event)

        with _open("routes.txt") as reader:
            _load_routes(conn, reader, batch_size, cancel_event=cancel_event)

        if "trips.txt" in members:
            with _open("trips.txt") as reader:
                _load_trips(conn, reader, batch_size, cancel_event=cancel_event)

        stop_times_count = 0
        if "stop_times.txt" in members:
            with _open("stop_times.txt") as reader:
                stop_times_count = _load_stop_times(conn, reader, batch_size, cancel_event=cancel_event)

        cal_bounds: tuple[str | None, str | None] = (None, None)
        if "calendar.txt" in members:
            with _open("calendar.txt") as reader:
                cal_bounds = _load_calendar(conn, reader, batch_size, cancel_event=cancel_event)

        cal_date_bounds: tuple[str | None, str | None] = (None, None)
        if "calendar_dates.txt" in members:
            with _open("calendar_dates.txt") as reader:
                cal_date_bounds = _load_calendar_dates(conn, reader, batch_size, cancel_event=cancel_event)

        feed_info_row: dict[str, str] = {}
        if "feed_info.txt" in members:
            with _open("feed_info.txt") as reader:
                feed_info_row = _load_feed_info(reader)

        min_date, max_date = _resolve_feed_date_bounds(cal_bounds, cal_date_bounds, feed_info_row)
        return agencies_summary, stop_times_count, min_date, max_date, feed_info_row

    @staticmethod
    def _finalize_sqlite_meta(
        conn: sqlite3.Connection,
        *,
        feed_id: str,
        download_info: dict[str, Any],
        agencies_summary: list[dict[str, str]],
        stop_times_count: int,
        min_date: str | None,
        max_date: str | None,
        feed_info_row: dict[str, str],
    ) -> dict[str, str]:
        stops_count = int(conn.execute("SELECT COUNT(*) FROM stops").fetchone()[0])
        routes_count = int(conn.execute("SELECT COUNT(*) FROM routes").fetchone()[0])
        trips_count = int(conn.execute("SELECT COUNT(*) FROM trips").fetchone()[0])

        now_iso = datetime.now(UTC).isoformat()
        meta_dict: dict[str, str] = {
            "schema_version": _SCHEMA_VERSION,
            "feed_id": feed_id,
            "checked_at": now_iso,
            "downloaded_at": now_iso,
            "etag": _sanitize_header_value(download_info.get("etag")) or "",
            "last_modified": _sanitize_header_value(download_info.get("last_modified")) or "",
            "final_url": download_info.get("final_url") or "",
            "min_date": min_date or "",
            "max_date": max_date or "",
            "routes_count": str(routes_count),
            "stops_count": str(stops_count),
            "trips_count": str(trips_count),
            "stop_times_count": str(stop_times_count),
            "feed_publisher_name": feed_info_row.get("feed_publisher_name", ""),
            "feed_version": feed_info_row.get("feed_version", ""),
            "agencies_json": json.dumps(agencies_summary, ensure_ascii=False),
        }
        # Commit bulk load before switching PRAGMA synchronous=FULL, then commit meta durably.
        conn.commit()
        conn.execute("PRAGMA synchronous=FULL")
        conn.executemany(
            "INSERT OR REPLACE INTO meta(key, value) VALUES (?, ?)",
            list(meta_dict.items()),
        )
        conn.commit()
        return meta_dict

    def _build_sqlite_from_zip(
        self,
        feed_id: str,
        zip_path: Path,
        final_db_path: Path,
        download_info: dict[str, Any],
        *,
        cancel_event: threading.Event | None = None,
    ) -> dict[str, str]:
        source = f"gtfs:{feed_id}"
        tmp_db_path = final_db_path.parent / f"{feed_id}.{os.getpid()}.{uuid.uuid4().hex}.sqlite.tmp"

        conn: sqlite3.Connection | None = None
        try:
            _check_cancelled(cancel_event)
            final_db_path.parent.mkdir(parents=True, exist_ok=True)
            try:
                zf = zipfile.ZipFile(zip_path, "r")
            except zipfile.BadZipFile as exc:
                raise UpstreamError(
                    source=source,
                    message=f"Downloaded GTFS archive for {feed_id!r} is not a valid ZIP file.",
                ) from exc

            with zf:
                members = _select_whitelisted_members(zf)
                if "stops.txt" not in members or "routes.txt" not in members:
                    raise UpstreamError(
                        source=source,
                        message=(f"GTFS archive for {feed_id!r} is missing required stops.txt or routes.txt."),
                    )
                _validate_declared_sizes(members, self.MAX_UNCOMPRESSED_BYTES, source)
                _check_cancelled(cancel_event)

                conn = _open_sqlite(tmp_db_path, readonly=False)
                conn.execute("PRAGMA synchronous=OFF")
                conn.execute("PRAGMA temp_store=MEMORY")
                _init_schema(conn)

                agencies_summary, stop_times_count, min_date, max_date, feed_info_row = self._populate_sqlite_from_zip(
                    conn,
                    zf,
                    members,
                    source=source,
                    cancel_event=cancel_event,
                )
                _check_cancelled(cancel_event)
                _create_indexes(conn)
                _check_cancelled(cancel_event)
                meta_dict = self._finalize_sqlite_meta(
                    conn,
                    feed_id=feed_id,
                    download_info=download_info,
                    agencies_summary=agencies_summary,
                    stop_times_count=stop_times_count,
                    min_date=min_date,
                    max_date=max_date,
                    feed_info_row=feed_info_row,
                )
                conn.close()
                conn = None

            _check_cancelled(cancel_event)
            os.replace(tmp_db_path, final_db_path)
            _check_cancelled(cancel_event)
            self._write_meta_sidecar(final_db_path, meta_dict, source=source)
            return meta_dict
        except (UpstreamError, _BuildCancelled):
            raise
        except (
            sqlite3.Error,
            OSError,
            zipfile.BadZipFile,
            zipfile.LargeZipFile,
            zlib.error,
            lzma.LZMAError,
            struct.error,
            csv.Error,
            EOFError,
            OverflowError,
            RuntimeError,
        ) as exc:
            raise UpstreamError(
                source=source,
                message=f"Failed to index GTFS archive for {feed_id!r}: {exc}",
            ) from exc
        finally:
            if conn is not None:
                with contextlib.suppress(sqlite3.Error):
                    conn.close()
            _unlink_quietly(tmp_db_path)

    async def _run_build_cancellable(
        self,
        feed_id: str,
        tmp_zip: Path,
        db_path: Path,
        download_info: dict[str, Any],
    ) -> dict[str, str]:
        cancel_event = threading.Event()
        build_task = asyncio.create_task(
            asyncio.to_thread(
                self._build_sqlite_from_zip,
                feed_id,
                tmp_zip,
                db_path,
                download_info,
                cancel_event=cancel_event,
            )
        )
        try:
            return await asyncio.shield(build_task)
        except asyncio.CancelledError:
            cancel_event.set()
            while not build_task.done():
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await asyncio.shield(build_task)
            with contextlib.suppress(Exception):
                build_task.result()
            raise

    async def ensure_feed(self, feed_id: str, *, refresh: bool = False) -> dict[str, Any]:
        """Ensure the GTFS feed SQLite cache is present and fresh, downloading/indexing lazily."""
        spec = self._get_spec(feed_id)
        busone_hdrs = self._http.busone_headers() if spec.requires_busone else {}
        source = f"gtfs:{spec.feed_id}"
        db_path = self._db_path(spec.feed_id)

        async with self._get_lock(spec.feed_id):
            compatible_meta = await asyncio.to_thread(self._load_compatible_meta, db_path)
            if compatible_meta is not None and not refresh and self._is_fresh(compatible_meta):
                return self._format_feed_status(spec, compatible_meta)

            tmp_zip = self._http.config.cache_dir / f"{spec.feed_id}.{os.getpid()}.{uuid.uuid4().hex}.zip.tmp"
            try:
                async with self._feed_file_lock(db_path, source=source):
                    compatible_meta = await asyncio.to_thread(self._load_compatible_meta, db_path)
                    if compatible_meta is not None and not refresh and self._is_fresh(compatible_meta):
                        return self._format_feed_status(spec, compatible_meta)

                    req_headers = _build_conditional_headers(busone_hdrs, compatible_meta)
                    try:
                        dl = await self._http.stream_to_file(
                            spec.url,
                            tmp_zip,
                            source=source,
                            headers=req_headers or None,
                            max_bytes=self.MAX_COMPRESSED_BYTES,
                        )
                    except OSError as exc:
                        raise UpstreamError(
                            source=source,
                            message=f"Failed writing GTFS cache for {spec.feed_id!r}: {exc}",
                        ) from exc
                    if dl["status_code"] == 304:
                        if compatible_meta is None:
                            raise UpstreamError(
                                source=source,
                                message=(
                                    "Upstream returned HTTP 304 Not Modified without a compatible local cached DB."
                                ),
                                status_code=304,
                            )
                        updated_meta = await asyncio.to_thread(
                            self._record_not_modified,
                            db_path,
                            compatible_meta,
                            dl.get("etag"),
                            dl.get("last_modified"),
                            source=source,
                        )
                        return self._format_feed_status(spec, updated_meta)

                    built_meta = await self._run_build_cancellable(spec.feed_id, tmp_zip, db_path, dl)
                    return self._format_feed_status(spec, built_meta)
            except UpstreamError as exc:
                if compatible_meta is not None and not refresh:
                    fallback = self._format_feed_status(spec, compatible_meta)
                    fallback["stale_cache_warning"] = (
                        f"GTFS refresh failed ({exc}); serving stale local cache "
                        f"downloaded at {compatible_meta.get('downloaded_at') or 'unknown'}."
                    )
                    return fallback
                raise
            finally:
                _unlink_quietly(tmp_zip)

    @staticmethod
    def _format_and_score_stop_row(
        row: sqlite3.Row,
        *,
        q_raw: str,
        q_folded: str,
        lat: float | None,
        lon: float | None,
        radius_km: float,
    ) -> tuple[Any, dict[str, Any]] | None:
        dist: float | None = None
        if lat is not None and lon is not None:
            s_lat = row["stop_lat"]
            s_lon = row["stop_lon"]
            if s_lat is None or s_lon is None:
                return None
            dist = haversine_km(lat, lon, float(s_lat), float(s_lon))
            if dist > radius_km:
                return None

        item: dict[str, Any] = {
            "stop_id": row["stop_id"],
            "stop_name": row["stop_name"],
            "lat": row["stop_lat"],
            "lon": row["stop_lon"],
            "location_type": row["location_type"],
        }
        if row["stop_code"]:
            item["stop_code"] = row["stop_code"]
        if row["parent_station"]:
            item["parent_station"] = row["parent_station"]
        if row["platform_code"]:
            item["platform_code"] = row["platform_code"]
        if dist is not None:
            item["distance_km"] = round(dist, 3)

        lt_rank = _location_type_rank(row["location_type"])
        if dist is not None:
            sort_key: Any = (dist, lt_rank, row["stop_name"])
        elif q_folded:
            exact_id = 0 if row["stop_id"] == q_raw else 1
            exact_code = 0 if row["stop_code_folded"] and row["stop_code_folded"] == q_folded else 1
            exact_name = 0 if row["stop_name_folded"] == q_folded else 1
            prefix_match = 0 if row["stop_name_folded"].startswith(q_folded) else 1
            sort_key = (
                exact_id,
                exact_code,
                exact_name,
                lt_rank,
                prefix_match,
                len(row["stop_name"]),
                row["stop_id"],
            )
        else:
            sort_key = (lt_rank, row["stop_name"], row["stop_id"])
        return (sort_key, item)

    @classmethod
    def _search_stops_sync(
        cls,
        conn: sqlite3.Connection,
        q_raw: str,
        q_folded: str,
        lat: float | None,
        lon: float | None,
        radius_km: float,
        limit: int,
    ) -> tuple[list[dict[str, Any]], int]:
        sql = f"{_STOPS_SELECT} WHERE 1=1"
        params: list[Any] = []
        if q_folded:
            like_pat = f"%{_escape_like(q_folded)}%"
            sql += " AND (stop_name_folded LIKE ? ESCAPE '\\' OR stop_id = ? OR stop_code_folded = ?)"
            params.extend([like_pat, q_raw, q_folded])

        if lat is not None and lon is not None:
            lat_min, lat_max, lon_bounds = _geo_bounding_box(lat, lon, radius_km)
            sql += " AND stop_lat IS NOT NULL AND stop_lon IS NOT NULL AND stop_lat BETWEEN ? AND ?"
            params.extend([lat_min, lat_max])
            if lon_bounds is not None:
                sql += " AND stop_lon BETWEEN ? AND ?"
                params.extend([lon_bounds[0], lon_bounds[1]])

        scored: list[tuple[Any, dict[str, Any]]] = []
        for row in conn.execute(sql, params):
            entry = cls._format_and_score_stop_row(
                row,
                q_raw=q_raw,
                q_folded=q_folded,
                lat=lat,
                lon=lon,
                radius_km=radius_km,
            )
            if entry is not None:
                scored.append(entry)

        scored.sort(key=lambda pair: pair[0])
        return [item for _, item in scored[:limit]], len(scored)

    @staticmethod
    def _search_routes_sync(
        conn: sqlite3.Connection,
        q_raw: str,
        q_folded: str,
        limit: int,
    ) -> tuple[list[dict[str, Any]], int]:
        sql = (
            "SELECT route_id, route_id_folded, agency_id, route_short_name, "
            "route_short_name_folded, route_long_name, route_long_name_folded, "
            "route_type "
            "FROM routes WHERE 1=1"
        )
        params: list[Any] = []
        if q_folded:
            like_pat = f"%{_escape_like(q_folded)}%"
            sql += (
                " AND (route_short_name_folded LIKE ? ESCAPE '\\' "
                "OR route_long_name_folded LIKE ? ESCAPE '\\' "
                "OR route_id_folded = ? "
                "OR route_id = ?)"
            )
            params.extend([like_pat, like_pat, q_folded, q_raw])

        rows = conn.execute(sql, params).fetchall()
        scored_routes: list[tuple[Any, dict[str, Any]]] = []
        for row in rows:
            r_type = row["route_type"]
            item: dict[str, Any] = {
                "route_id": row["route_id"],
                "route_short_name": row["route_short_name"],
                "route_long_name": row["route_long_name"],
                "route_type": r_type,
                "route_type_label": route_type_label(r_type),
            }
            if row["agency_id"]:
                item["agency_id"] = row["agency_id"]
            if q_folded:
                exact_short_or_id = (
                    0 if (row["route_short_name_folded"] == q_folded or row["route_id_folded"] == q_folded) else 1
                )
                prefix_short = (
                    0
                    if (
                        row["route_short_name_folded"].startswith(q_folded)
                        or row["route_id_folded"].startswith(q_folded)
                    )
                    else 1
                )
                sort_key: Any = (
                    exact_short_or_id,
                    prefix_short,
                    row["route_short_name"],
                    row["route_long_name"],
                )
            else:
                sort_key = (row["route_short_name"], row["route_long_name"], row["route_id"])
            scored_routes.append((sort_key, item))

        scored_routes.sort(key=lambda pair: pair[0])
        return [item for _, item in scored_routes[:limit]], len(scored_routes)

    def _search_sync(
        self,
        db_path: Path,
        kind: str,
        query: str | None,
        lat: float | None,
        lon: float | None,
        radius_km: float,
        limit: int,
        *,
        source: str = "gtfs",
    ) -> tuple[list[dict[str, Any]], int]:
        with _readonly_query_db(db_path, source=source) as conn:
            q_raw = (query or "").strip()
            q_folded = fold_text(q_raw) if q_raw else ""
            if q_raw and not q_folded:
                return [], 0
            if kind == "stops":
                return self._search_stops_sync(conn, q_raw, q_folded, lat, lon, radius_km, limit)
            return self._search_routes_sync(conn, q_raw, q_folded, limit)

    async def search(
        self,
        feed_id: str,
        *,
        kind: str = "stops",
        query: str | int | None = None,
        lat: float | None = None,
        lon: float | None = None,
        radius_km: float | None = None,
        limit: int = 20,
        refresh: bool = False,
    ) -> dict[str, Any]:
        """Search stops or routes in a locally indexed GTFS feed (lazy-downloading on demand)."""
        norm_kind = (clean_str(kind) or "").lower()
        if norm_kind not in ("stops", "routes"):
            raise ValueError(f"Invalid search kind {kind!r}. Expected 'stops' or 'routes'.")
        normalized_query = normalize_str_or_int(query, name="query", required=False)
        if norm_kind == "routes":
            if lat is not None or lon is not None or radius_km is not None:
                raise ValueError("lat/lon/radius_km proximity filtering applies only when kind='stops'.")
            coords: tuple[float, float] | None = None
            effective_radius_km = 1.0
        else:
            coords, validated_radius = validate_proximity(lat, lon, radius_km, default_radius_km=1.0)
            effective_radius_km = validated_radius if validated_radius is not None else 1.0
        capped_limit = clamp_limit(limit, default=20, max_limit=100)

        spec = self._get_spec(feed_id)
        source = f"gtfs:{spec.feed_id}"
        feed_meta = await self.ensure_feed(spec.feed_id, refresh=refresh)
        db_path = self._db_path(spec.feed_id)
        v_lat, v_lon = coords if coords is not None else (None, None)

        results, total_matched = await asyncio.to_thread(
            self._search_sync,
            db_path,
            norm_kind,
            normalized_query,
            v_lat,
            v_lon,
            effective_radius_km,
            capped_limit,
            source=source,
        )
        response: dict[str, Any] = {
            "source": "gtfs",
            "feed_id": spec.feed_id,
            "feed_name": spec.name,
            "kind": norm_kind,
            "query": normalized_query,
            "count": len(results),
            "total_matched": total_matched,
            "results": results,
            "min_date": feed_meta.get("min_date"),
            "max_date": feed_meta.get("max_date"),
            "attribution": spec.attribution,
        }
        if "stale_cache_warning" in feed_meta:
            response["stale_cache_warning"] = feed_meta["stale_cache_warning"]
        return response

    def _resolve_stop_sync(
        self,
        conn: sqlite3.Connection,
        stop_query: str,
        *,
        source: str = "gtfs",
    ) -> tuple[sqlite3.Row, list[dict[str, Any]]]:
        """Resolve stop by: (1) stop_id, (2) stop_code, (3) exact folded name, (4) substring name."""
        raw = stop_query.strip()
        folded = fold_text(raw)

        # 1. Exact stop_id match
        row = conn.execute(f"{_STOPS_SELECT} WHERE stop_id = ?", (raw,)).fetchone()
        if row is not None:
            return row, []

        if not folded:
            raise UpstreamError(
                source=source,
                message=f"Stop {stop_query!r} not found in GTFS feed.",
                hint="Use gtfs_search(kind='stops') to discover valid stop names or stop_ids.",
            )

        # 2. Exact case- and accent-insensitive stop_code match
        code_rows = conn.execute(
            f"{_STOPS_SELECT} WHERE stop_code_folded != '' AND stop_code_folded = ? {_STOPS_ORDER_BY}",
            (folded,),
        ).fetchall()
        if code_rows:
            top = code_rows[0]
            candidates = self._build_candidate_stops(code_rows, top["stop_id"])
            return top, candidates

        # 3. Exact case-insensitive / accent-folded stop_name match (hub > stop/platform > entrance)
        exact_rows = conn.execute(
            f"{_STOPS_SELECT} WHERE stop_name_folded = ? {_STOPS_ORDER_BY}",
            (folded,),
        ).fetchall()
        if exact_rows:
            top = exact_rows[0]
            candidates = self._build_candidate_stops(exact_rows, top["stop_id"])
            return top, candidates

        # 4. Substring stop_name match (hub > stop/platform > entrance, then prefix match)
        like_pat = f"%{_escape_like(folded)}%"
        sub_rows = conn.execute(
            f"{_STOPS_SELECT} WHERE stop_name_folded LIKE ? ESCAPE '\\'",
            (like_pat,),
        ).fetchall()
        if sub_rows:
            sub_rows_sorted = sorted(
                sub_rows,
                key=lambda r: (
                    _location_type_rank(r["location_type"]),
                    0 if r["stop_name_folded"].startswith(folded) else 1,
                    0 if not r["parent_station"] else 1,
                    len(r["stop_name"]),
                    r["stop_id"],
                ),
            )
            top = sub_rows_sorted[0]
            candidates = self._build_candidate_stops(sub_rows_sorted, top["stop_id"])
            return top, candidates

        raise UpstreamError(
            source=source,
            message=f"Stop {stop_query!r} not found in GTFS feed.",
            hint="Use gtfs_search(kind='stops') to discover valid stop names or stop_ids.",
        )

    @staticmethod
    def _build_candidate_stops(rows: list[sqlite3.Row], matched_stop_id: str) -> list[dict[str, Any]]:
        """Build disambiguation list excluding children of the chosen parent station."""
        distinct: list[dict[str, Any]] = []
        for row in rows:
            if row["parent_station"] == matched_stop_id:
                continue
            item: dict[str, Any] = {
                "stop_id": row["stop_id"],
                "stop_name": row["stop_name"],
                "location_type": row["location_type"],
            }
            if row["stop_lat"] is not None and row["stop_lon"] is not None:
                item["lat"] = row["stop_lat"]
                item["lon"] = row["stop_lon"]
            if row["parent_station"]:
                item["parent_station"] = row["parent_station"]
            distinct.append(item)
            if len(distinct) >= 10:
                break
        return distinct if len(distinct) > 1 else []

    @staticmethod
    def _active_services_sync(conn: sqlite3.Connection, service_date: date) -> set[str]:
        ymd = _format_ymd(service_date)
        weekday_col = _WEEKDAY_COLUMNS[service_date.weekday()]
        active: set[str] = {
            row[0]
            for row in conn.execute(
                f"SELECT service_id FROM calendar WHERE {weekday_col} = 1 AND start_date <= ? AND end_date >= ?",
                (ymd, ymd),
            ).fetchall()
        }
        for service_id, exc_type in conn.execute(
            "SELECT service_id, exception_type FROM calendar_dates WHERE date = ?",
            (ymd,),
        ).fetchall():
            if exc_type == 1:
                active.add(service_id)
            elif exc_type == 2:
                active.discard(service_id)
        return active

    @staticmethod
    def _build_ephemeris_query(
        stop_ids: list[str],
        min_sec: int,
        max_sec: int,
        *,
        include_arrivals: bool,
        route_filter_folded: str | None,
    ) -> tuple[str, list[Any]]:
        placeholders = ",".join("?" for _ in stop_ids)
        sql = (
            "SELECT st.trip_id, st.stop_sequence, st.stop_id, st.arrival_sec, "
            "st.departure_sec, st.stop_headsign, st.pickup_type, "
            "t.service_id, t.route_id, t.trip_headsign, t.trip_short_name, t.direction_id, "
            "r.route_short_name, r.route_short_name_folded, r.route_long_name, r.route_type, "
            "s.stop_name, s.platform_code "
            "FROM stop_times st "
            "JOIN trips t ON t.trip_id = st.trip_id "
            "JOIN routes r ON r.route_id = t.route_id "
            "JOIN stops s ON s.stop_id = st.stop_id "
            f"WHERE st.stop_id IN ({placeholders}) "
        )
        params: list[Any] = [*stop_ids]
        if include_arrivals:
            sql += (
                "AND ((st.departure_sec BETWEEN ? AND ?) "
                "OR (st.departure_sec IS NULL AND st.arrival_sec BETWEEN ? AND ?))"
            )
            params.extend([min_sec, max_sec, min_sec, max_sec])
        else:
            sql += (
                "AND st.departure_sec BETWEEN ? AND ? "
                "AND COALESCE(st.pickup_type, 0) != 1 "
                "AND NOT (t.stop_count > 1 AND t.max_stop_seq IS NOT NULL "
                "AND st.stop_sequence = t.max_stop_seq)"
            )
            params.extend([min_sec, max_sec])
        if route_filter_folded is not None:
            sql += " AND (r.route_short_name_folded = ? OR r.route_id_folded = ?)"
            params.extend([route_filter_folded, route_filter_folded])
        return sql, params

    @staticmethod
    def _project_ephemeris_row(
        row: sqlite3.Row,
        anchor_utc: datetime,
        svc_date_iso: str,
        win_start_utc: datetime,
        win_end_utc: datetime,
    ) -> tuple[tuple[str, str, int, str, int], tuple[datetime, str, str, int, dict[str, Any]]] | None:
        dep_sec_raw = row["departure_sec"]
        arr_sec_raw = row["arrival_sec"]
        if dep_sec_raw is not None:
            event_sec = int(dep_sec_raw)
        elif arr_sec_raw is not None:
            event_sec = int(arr_sec_raw)
        else:
            return None

        wall_utc = anchor_utc + timedelta(seconds=event_sec)
        if not (win_start_utc <= wall_utc <= win_end_utc):
            return None
        wall_dt = wall_utc.astimezone(ROME_TZ)

        stop_seq = int(row["stop_sequence"])
        dedup_key = (svc_date_iso, row["trip_id"], stop_seq, row["stop_id"], event_sec)
        arr_wall_time = (
            _wall_clock_from_anchor(anchor_utc, int(arr_sec_raw)).strftime("%H:%M:%S")
            if arr_sec_raw is not None
            else None
        )
        headsign = row["stop_headsign"] or row["trip_headsign"] or ""
        dep_item: dict[str, Any] = {
            "departure_time": wall_dt.strftime("%H:%M:%S") if dep_sec_raw is not None else None,
            "departure_datetime": wall_dt.isoformat() if dep_sec_raw is not None else None,
            "gtfs_departure_time": format_gtfs_seconds(int(dep_sec_raw)) if dep_sec_raw is not None else None,
            "arrival_time": arr_wall_time,
            "service_date": svc_date_iso,
            "route_id": row["route_id"],
            "route_short_name": row["route_short_name"],
            "route_long_name": row["route_long_name"],
            "route_type": row["route_type"],
            "route_type_label": route_type_label(row["route_type"]),
            "trip_id": row["trip_id"],
            "trip_headsign": headsign,
            "direction_id": row["direction_id"],
            "pickup_type": row["pickup_type"],
            "stop_id": row["stop_id"],
            "stop_name": row["stop_name"],
            "stop_sequence": row["stop_sequence"],
        }
        if dep_sec_raw is None:
            dep_item["arrival_datetime"] = wall_dt.isoformat()
        if row["trip_short_name"]:
            dep_item["trip_short_name"] = row["trip_short_name"]
        if row["platform_code"]:
            dep_item["platform_code"] = row["platform_code"]

        sort_entry = (wall_utc, row["route_short_name"] or "", row["trip_id"], stop_seq, dep_item)
        return dedup_key, sort_entry

    def _collect_ephemeris_entries(
        self,
        conn: sqlite3.Connection,
        expanded_stop_ids: list[str],
        slices: list[tuple[date, int, int]],
        *,
        route_filter_folded: str | None,
        include_arrivals: bool,
        win_start_utc: datetime,
        win_end_utc: datetime,
    ) -> list[tuple[datetime, str, str, int, dict[str, Any]]]:
        seen_keys: set[tuple[str, str, int, str, int]] = set()
        collected: list[tuple[datetime, str, str, int, dict[str, Any]]] = []
        for svc_date, min_sec, max_sec in slices:
            active_services = self._active_services_sync(conn, svc_date)
            if not active_services:
                continue
            anchor_utc = _service_day_anchor_utc(svc_date)
            svc_date_iso = svc_date.isoformat()

            # Chunk expanded_stop_ids to stay far below SQLite parameter limits
            for i in range(0, len(expanded_stop_ids), 500):
                chunk = expanded_stop_ids[i : i + 500]
                sql, params = self._build_ephemeris_query(
                    chunk,
                    min_sec,
                    max_sec,
                    include_arrivals=include_arrivals,
                    route_filter_folded=route_filter_folded,
                )
                for row in conn.execute(sql, params):
                    if row["service_id"] not in active_services:
                        continue
                    projected = self._project_ephemeris_row(row, anchor_utc, svc_date_iso, win_start_utc, win_end_utc)
                    if projected is None:
                        continue
                    dedup_key, sort_entry = projected
                    if dedup_key in seen_keys:
                        continue
                    seen_keys.add(dedup_key)
                    collected.append(sort_entry)
        return collected

    def _ephemeris_sync(
        self,
        db_path: Path,
        stop_query: str,
        target_date: date,
        win_start_utc: datetime,
        win_end_utc: datetime,
        route_short_name: str | None,
        limit: int,
        *,
        include_arrivals: bool = False,
        source: str = "gtfs",
    ) -> dict[str, Any]:
        with _readonly_query_db(db_path, source=source) as conn:
            matched_stop, candidate_stops = self._resolve_stop_sync(conn, stop_query, source=source)
            matched_id = matched_stop["stop_id"]

            # Parent station expansion: include boarding child stops/stations (location_type 0 or 1 only)
            child_ids = [
                r[0]
                for r in conn.execute(
                    "SELECT stop_id FROM stops WHERE parent_station = ? AND COALESCE(location_type, 0) IN (0, 1)",
                    (matched_id,),
                ).fetchall()
            ]
            expanded_stop_ids = sorted({matched_id, *child_ids})
            slices = _compute_service_slices(target_date, win_start_utc, win_end_utc)

            route_raw = clean_str(route_short_name)
            route_filter_folded = fold_text(route_raw) if route_raw is not None else None
            unmatchable_route = route_raw is not None and not route_filter_folded

            collected = (
                []
                if unmatchable_route
                else self._collect_ephemeris_entries(
                    conn,
                    expanded_stop_ids,
                    slices,
                    route_filter_folded=route_filter_folded,
                    include_arrivals=include_arrivals,
                    win_start_utc=win_start_utc,
                    win_end_utc=win_end_utc,
                )
            )

            collected.sort(key=lambda entry: (entry[0], entry[1], entry[2], entry[3]))
            total_matched = len(collected)
            departures = [entry[4] for entry in collected[:limit]]

            stop_summary: dict[str, Any] = {
                "stop_id": matched_id,
                "stop_name": matched_stop["stop_name"],
                "location_type": matched_stop["location_type"],
                "lat": matched_stop["stop_lat"],
                "lon": matched_stop["stop_lon"],
                "expanded_stop_ids": expanded_stop_ids,
            }
            if matched_stop["stop_code"]:
                stop_summary["stop_code"] = matched_stop["stop_code"]

            result: dict[str, Any] = {
                "stop": stop_summary,
                "departures": departures,
                "total_matched": total_matched,
            }
            if candidate_stops:
                result["candidate_stops"] = candidate_stops
            return result

    async def stop_ephemeris(
        self,
        feed_id: str,
        stop: str | int,
        *,
        date: str | None = None,
        start_time: str | None = None,
        end_time: str | None = None,
        route_short_name: str | int | None = None,
        include_arrivals: bool = False,
        limit: int = 30,
        refresh: bool = False,
    ) -> dict[str, Any]:
        """Compute scheduled departures at a stop with full GTFS calendar & overnight support."""
        stop_query = normalize_str_or_int(stop, name="stop", required=True)
        normalized_route = normalize_str_or_int(route_short_name, name="route_short_name", required=False)
        capped_limit = clamp_limit(limit, default=30, max_limit=200)

        now = rome_now()
        parsed_date = parse_date_rome(date, accept_compact_ymd=True)
        target_date = parsed_date if parsed_date is not None else now.date()

        win_start_utc, win_end_utc, start_hhmm, end_hhmm, cross_midnight = _compute_ephemeris_window(
            target_date, now, start_time, end_time
        )

        spec = self._get_spec(feed_id)
        source = f"gtfs:{spec.feed_id}"
        feed_meta = await self.ensure_feed(spec.feed_id, refresh=refresh)
        db_path = self._db_path(spec.feed_id)

        computed = await asyncio.to_thread(
            self._ephemeris_sync,
            db_path,
            stop_query,
            target_date,
            win_start_utc,
            win_end_utc,
            normalized_route,
            capped_limit,
            include_arrivals=include_arrivals,
            source=source,
        )

        departures = computed["departures"]
        target_iso = target_date.isoformat()
        min_iso = _format_gtfs_date(feed_meta.get("min_date"))
        max_iso = _format_gtfs_date(feed_meta.get("max_date"))
        response: dict[str, Any] = {
            "source": "gtfs",
            "feed_id": spec.feed_id,
            "feed_name": spec.name,
            "stop": computed["stop"],
            "date": target_iso,
            "window": {
                "start_time": start_hhmm,
                "end_time": end_hhmm,
                "cross_midnight": cross_midnight,
            },
            "route_filter": normalized_route,
            "count": len(departures),
            "total_matched": computed["total_matched"],
            "departures": departures,
            "min_date": min_iso,
            "max_date": max_iso,
            "attribution": spec.attribution,
        }
        if "candidate_stops" in computed:
            response["candidate_stops"] = computed["candidate_stops"]

        if (min_iso and target_iso < min_iso) or (max_iso and target_iso > max_iso):
            response["date_out_of_range_warning"] = (
                f"Requested date {target_iso} is outside feed calendar bounds [{min_iso or '?'} .. {max_iso or '?'}]."
            )

        if "stale_cache_warning" in feed_meta:
            response["stale_cache_warning"] = feed_meta["stale_cache_warning"]

        return response


__all__ = [
    "WHITELISTED_FILES",
    "GtfsEngine",
    "format_gtfs_seconds",
    "parse_gtfs_time",
    "route_type_label",
]
