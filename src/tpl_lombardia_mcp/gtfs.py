"""Lazy local GTFS static downloader, atomic SQLite indexer, and ephemeris engine."""

from __future__ import annotations

import asyncio
import csv
import io
import json
import math
import os
import sqlite3
import uuid
import zipfile
import zlib
from datetime import UTC, date, datetime, timedelta
from pathlib import Path, PurePosixPath
from typing import Any

from .config import GTFS_FEEDS, ROME_TZ, GtfsFeedSpec
from .http_client import HttpClient, UpstreamError, fold_text, haversine_km, rome_now

_SCHEMA_VERSION = "1"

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


def parse_gtfs_time(raw: str | None) -> int | None:
    """Parse GTFS H:MM:SS / HH:MM:SS (including >=24:00:00) into integer seconds, or None if blank/invalid."""
    if raw is None:
        return None
    text = raw.strip()
    if not text:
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
    if hours < 0 or not (0 <= minutes < 60) or not (0 <= seconds < 60):
        return None
    return hours * 3600 + minutes * 60 + seconds


def format_gtfs_seconds(sec: int | None) -> str | None:
    """Format GTFS integer seconds back to HH:MM:SS (preserving hours >= 24)."""
    if sec is None:
        return None
    hours, rem = divmod(sec, 3600)
    minutes, seconds = divmod(rem, 60)
    return f"{hours:02d}:{minutes:02d}:{seconds:02d}"


def _parse_clock_time(raw: str, *, field_name: str) -> int:
    text = raw.strip()
    parts = text.split(":")
    if len(parts) not in (2, 3):
        raise UpstreamError(
            source="gtfs",
            message=f"Invalid {field_name} format: {raw!r}. Expected HH:MM or HH:MM:SS.",
        )
    try:
        hours = int(parts[0])
        minutes = int(parts[1])
        seconds = int(parts[2]) if len(parts) == 3 else 0
    except ValueError as exc:
        raise UpstreamError(
            source="gtfs",
            message=f"Invalid {field_name} value: {raw!r}. Expected HH:MM or HH:MM:SS.",
        ) from exc
    if hours == 24 and minutes == 0 and seconds == 0:
        return 86400
    if not (0 <= hours <= 23 and 0 <= minutes < 60 and 0 <= seconds < 60):
        raise UpstreamError(
            source="gtfs",
            message=f"Out-of-range {field_name}: {raw!r}. Expected 00:00..23:59 (or 24:00).",
        )
    return hours * 3600 + minutes * 60 + seconds


def _parse_query_date(raw: str) -> date:
    text = raw.strip()
    if len(text) == 8 and text.isdigit():
        text = f"{text[:4]}-{text[4:6]}-{text[6:8]}"
    try:
        return date.fromisoformat(text)
    except ValueError as exc:
        raise UpstreamError(
            source="gtfs",
            message=f"Invalid date {raw!r}. Expected YYYY-MM-DD or YYYYMMDD.",
        ) from exc


def _format_hhmm(sec: int) -> str:
    hours, rem = divmod(sec, 3600)
    minutes = rem // 60
    return f"{hours:02d}:{minutes:02d}"


def _format_ymd_iso(ymd: str | None) -> str | None:
    if not ymd or len(ymd) != 8 or not ymd.isdigit():
        return ymd or None
    return f"{ymd[:4]}-{ymd[4:6]}-{ymd[6:8]}"


def _is_valid_ymd(raw: str) -> bool:
    if len(raw) != 8 or not raw.isdigit():
        return False
    try:
        date(int(raw[:4]), int(raw[4:6]), int(raw[6:8]))
    except ValueError:
        return False
    return True


def _escape_like(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _col(row: dict[str, Any], name: str) -> str:
    val = row.get(name)
    if val is None:
        return ""
    return str(val).strip()


def _int_or_none(raw: str) -> int | None:
    if not raw:
        return None
    try:
        return int(raw)
    except ValueError:
        return None


def _int_or_zero(raw: str) -> int:
    val = _int_or_none(raw)
    return val if val is not None else 0


def _float_or_none(raw: str) -> float | None:
    if not raw:
        return None
    try:
        val = float(raw)
    except ValueError:
        return None
    return val if math.isfinite(val) else None


def _wall_clock_dt(service_date: date, sec: int) -> datetime:
    day_offset, sec_of_day = divmod(sec, 86400)
    wall_date = service_date + timedelta(days=day_offset)
    hours, rem = divmod(sec_of_day, 3600)
    minutes, seconds = divmod(rem, 60)
    return datetime(wall_date.year, wall_date.month, wall_date.day, hours, minutes, seconds, tzinfo=ROME_TZ)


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
    ) -> None:
        self._raw = raw
        self._max_bytes = max_bytes
        self._total_counter = total_counter
        self._member_bytes = 0
        self._source = source
        self._member_name = member_name

    def readable(self) -> bool:
        return True

    def readinto(self, b: Any) -> int:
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
    selected: dict[str, tuple[int, zipfile.ZipInfo]] = {}
    for info in zf.infolist():
        if info.is_dir():
            continue
        raw_name = info.filename.replace("\\", "/")
        if raw_name.startswith("/"):
            continue
        parts = tuple(p for p in PurePosixPath(raw_name).parts if p not in ("", "."))
        if not parts or any(p == ".." for p in parts):
            continue
        if parts[0] == "__MACOSX" or parts[-1].startswith("._"):
            continue
        # Only accept root-level files (depth 1) or single-subdirectory packaged files (depth 2)
        if len(parts) > 2:
            continue
        basename = parts[-1]
        if basename not in WHITELISTED_FILES:
            continue
        existing = selected.get(basename)
        if existing is None or len(parts) < existing[0]:
            selected[basename] = (len(parts), info)
    return {name: pair[1] for name, pair in selected.items()}


def _open_csv_member(
    zf: zipfile.ZipFile,
    info: zipfile.ZipInfo,
    *,
    max_bytes: int,
    total_counter: list[int],
    source: str,
) -> tuple[csv.DictReader[str], io.TextIOWrapper]:
    raw_stream = zf.open(info, "r")
    bounded = _BoundedZipMemberStream(
        raw_stream,
        max_bytes=max_bytes,
        total_counter=total_counter,
        source=source,
        member_name=info.filename,
    )
    buffered = io.BufferedReader(bounded)
    text_stream = io.TextIOWrapper(buffered, encoding="utf-8-sig", errors="replace", newline="")
    reader: csv.DictReader[str] = csv.DictReader(text_stream, restval="")
    if reader.fieldnames is not None:
        reader.fieldnames = [name.strip() for name in reader.fieldnames]
    return reader, text_stream


def _open_sqlite(path: Path, *, readonly: bool = False) -> sqlite3.Connection:
    conn = sqlite3.connect(str(path), timeout=5.0)
    conn.execute("PRAGMA busy_timeout=5000")
    if readonly:
        conn.execute("PRAGMA query_only=ON")
    else:
        conn.execute("PRAGMA journal_mode=DELETE")
    return conn


def _init_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE meta (
            key TEXT PRIMARY KEY,
            value TEXT
        );
        CREATE TABLE agency (
            agency_id TEXT,
            agency_name TEXT,
            agency_url TEXT,
            agency_timezone TEXT
        );
        CREATE TABLE stops (
            stop_id TEXT PRIMARY KEY,
            stop_code TEXT,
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
            direction_id INTEGER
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
        CREATE TABLE feed_info (
            feed_publisher_name TEXT,
            feed_publisher_url TEXT,
            feed_lang TEXT,
            feed_start_date TEXT,
            feed_end_date TEXT,
            feed_version TEXT
        );
        """
    )


def _create_indexes(conn: sqlite3.Connection) -> None:
    """Create targeted GTFS indexes (intentionally omitting unused stop_times(trip_id))."""
    conn.executescript(
        """
        CREATE INDEX idx_stops_name ON stops(stop_name);
        CREATE INDEX idx_stops_name_folded ON stops(stop_name_folded);
        CREATE INDEX idx_stops_parent ON stops(parent_station);
        CREATE INDEX idx_routes_short_name ON routes(route_short_name);
        CREATE INDEX idx_trips_service ON trips(service_id);
        CREATE INDEX idx_trips_route ON trips(route_id);
        CREATE INDEX idx_calendar_dates_date ON calendar_dates(date);
        CREATE INDEX idx_stop_times_stop_dep ON stop_times(stop_id, departure_sec);
        """
    )


def _insert_batched(
    conn: sqlite3.Connection,
    sql: str,
    rows_iter: Any,
    batch_size: int,
) -> int:
    batch: list[tuple[Any, ...]] = []
    count = 0
    for row in rows_iter:
        batch.append(row)
        count += 1
        if len(batch) >= batch_size:
            conn.executemany(sql, batch)
            batch.clear()
    if batch:
        conn.executemany(sql, batch)
    return count


class GtfsEngine:
    """Lazy on-demand GTFS static downloader, SQLite indexer, and calendar/ephemeris query engine."""

    MAX_COMPRESSED_BYTES: int = 150_000_000
    MAX_UNCOMPRESSED_BYTES: int = 1_500_000_000
    SQLITE_BATCH_SIZE: int = 5_000

    def __init__(self, http: HttpClient) -> None:
        self.http = http
        self._locks: dict[str, asyncio.Lock] = {}

    def _get_lock(self, feed_id: str) -> asyncio.Lock:
        lock = self._locks.get(feed_id)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[feed_id] = lock
        return lock

    def _db_path(self, feed_id: str) -> Path:
        return self.http.config.cache_dir / f"{feed_id}.sqlite"

    def _get_spec(self, feed_id: str) -> GtfsFeedSpec:
        normalized = feed_id.strip().lower()
        spec = GTFS_FEEDS.get(normalized)
        if spec is None:
            available = ", ".join(sorted(GTFS_FEEDS))
            raise UpstreamError(
                source="gtfs",
                message=f"Unknown GTFS feed_id: {feed_id!r}.",
                hint=f"Available GTFS feeds: {available}.",
            )
        return spec

    def _read_meta(self, db_path: Path) -> dict[str, str] | None:
        if not db_path.exists():
            return None
        try:
            conn = _open_sqlite(db_path, readonly=True)
        except sqlite3.Error:
            return None
        try:
            rows = conn.execute("SELECT key, value FROM meta").fetchall()
            if not rows:
                return None
            return {str(k): ("" if v is None else str(v)) for k, v in rows}
        except sqlite3.Error:
            return None
        finally:
            conn.close()

    def _is_fresh(self, meta: dict[str, str]) -> bool:
        if meta.get("schema_version") != _SCHEMA_VERSION:
            return False
        ttl_hours = self.http.config.gtfs_ttl_hours
        if ttl_hours <= 0:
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
        return age <= timedelta(hours=ttl_hours)

    def _format_feed_status(self, spec: GtfsFeedSpec, meta: dict[str, str] | None) -> dict[str, Any]:
        payload = spec.to_dict()
        enabled = not spec.requires_busone or self.http.config.enable_busone
        cached = meta is not None
        payload.update(
            {
                "enabled": enabled,
                "cached": cached,
                "checked_at": (meta.get("checked_at") or None) if meta else None,
                "downloaded_at": (meta.get("downloaded_at") or None) if meta else None,
                "min_date": (meta.get("min_date") or None) if meta else None,
                "max_date": (meta.get("max_date") or None) if meta else None,
                "routes_count": _int_or_none(meta.get("routes_count", "")) if meta else None,
                "stops_count": _int_or_none(meta.get("stops_count", "")) if meta else None,
                "trips_count": _int_or_none(meta.get("trips_count", "")) if meta else None,
            }
        )
        return payload

    def list_feeds_status(self) -> list[dict[str, Any]]:
        """Return metadata and local SQLite cache status for all configured GTFS feeds."""
        statuses: list[dict[str, Any]] = []
        for spec in GTFS_FEEDS.values():
            meta = self._read_meta(self._db_path(spec.feed_id))
            statuses.append(self._format_feed_status(spec, meta))
        return statuses

    def _touch_checked_at(
        self,
        db_path: Path,
        etag: str | None,
        last_modified: str | None,
    ) -> dict[str, str]:
        now_iso = datetime.now(UTC).isoformat()
        conn: sqlite3.Connection | None = None
        try:
            conn = _open_sqlite(db_path, readonly=False)
            updates: list[tuple[str, str]] = [("checked_at", now_iso)]
            if etag:
                updates.append(("etag", etag))
            if last_modified:
                updates.append(("last_modified", last_modified))
            conn.executemany("INSERT OR REPLACE INTO meta(key, value) VALUES (?, ?)", updates)
            conn.commit()
            rows = conn.execute("SELECT key, value FROM meta").fetchall()
            return {str(k): ("" if v is None else str(v)) for k, v in rows}
        except sqlite3.Error as exc:
            raise UpstreamError(
                source="gtfs",
                message=f"Failed to update local GTFS SQLite cache ({db_path.name}): {exc}",
            ) from exc
        finally:
            if conn is not None:
                try:
                    conn.close()
                except sqlite3.Error:
                    pass

    def _build_sqlite_from_zip(
        self,
        feed_id: str,
        zip_path: Path,
        final_db_path: Path,
        download_info: dict[str, Any],
    ) -> dict[str, str]:
        source = f"gtfs:{feed_id}"
        max_uncompressed = self.MAX_UNCOMPRESSED_BYTES
        batch_size = self.SQLITE_BATCH_SIZE
        tmp_db_path = final_db_path.parent / f"{feed_id}.{os.getpid()}.{uuid.uuid4().hex}.sqlite.tmp"
        final_db_path.parent.mkdir(parents=True, exist_ok=True)

        conn: sqlite3.Connection | None = None
        try:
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
                        message=(
                            f"GTFS archive for {feed_id!r} is missing required stops.txt or routes.txt."
                        ),
                    )

                # Upfront Zip Bomb check on declared ZipInfo.file_size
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

                conn = _open_sqlite(tmp_db_path, readonly=False)
                conn.execute("PRAGMA synchronous=OFF")
                conn.execute("PRAGMA temp_store=MEMORY")
                _init_schema(conn)

                total_decompressed = [0]
                agencies_summary: list[dict[str, str]] = []
                feed_info_row: dict[str, str] = {}

                # 1. agency.txt
                if "agency.txt" in members:
                    reader, stream = _open_csv_member(
                        zf,
                        members["agency.txt"],
                        max_bytes=max_uncompressed,
                        total_counter=total_decompressed,
                        source=source,
                    )
                    try:
                        def _agency_rows() -> Any:
                            for row in reader:
                                a_id = _col(row, "agency_id")
                                a_name = _col(row, "agency_name")
                                a_url = _col(row, "agency_url")
                                a_tz = _col(row, "agency_timezone")
                                if a_name:
                                    agencies_summary.append({"id": a_id, "name": a_name})
                                yield (a_id, a_name, a_url, a_tz)

                        _insert_batched(
                            conn,
                            "INSERT INTO agency (agency_id, agency_name, agency_url, agency_timezone) "
                            "VALUES (?, ?, ?, ?)",
                            _agency_rows(),
                            batch_size,
                        )
                    finally:
                        stream.close()

                # 2. stops.txt
                stops_count = 0
                if "stops.txt" in members:
                    reader, stream = _open_csv_member(
                        zf,
                        members["stops.txt"],
                        max_bytes=max_uncompressed,
                        total_counter=total_decompressed,
                        source=source,
                    )
                    try:
                        def _stop_rows() -> Any:
                            for row in reader:
                                stop_id = _col(row, "stop_id")
                                if not stop_id:
                                    continue
                                stop_name = _col(row, "stop_name")
                                yield (
                                    stop_id,
                                    _col(row, "stop_code"),
                                    stop_name,
                                    fold_text(stop_name),
                                    _float_or_none(_col(row, "stop_lat")),
                                    _float_or_none(_col(row, "stop_lon")),
                                    _int_or_zero(_col(row, "location_type")),
                                    _col(row, "parent_station"),
                                    _col(row, "platform_code"),
                                )

                        stops_count = _insert_batched(
                            conn,
                            "INSERT OR REPLACE INTO stops ("
                            "stop_id, stop_code, stop_name, stop_name_folded, "
                            "stop_lat, stop_lon, location_type, parent_station, platform_code"
                            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                            _stop_rows(),
                            batch_size,
                        )
                    finally:
                        stream.close()

                # 3. routes.txt
                routes_count = 0
                if "routes.txt" in members:
                    reader, stream = _open_csv_member(
                        zf,
                        members["routes.txt"],
                        max_bytes=max_uncompressed,
                        total_counter=total_decompressed,
                        source=source,
                    )
                    try:
                        def _route_rows() -> Any:
                            for row in reader:
                                route_id = _col(row, "route_id")
                                if not route_id:
                                    continue
                                short_name = _col(row, "route_short_name")
                                long_name = _col(row, "route_long_name")
                                r_type = _int_or_none(_col(row, "route_type"))
                                yield (
                                    route_id,
                                    _col(row, "agency_id"),
                                    short_name,
                                    fold_text(short_name),
                                    long_name,
                                    fold_text(long_name),
                                    r_type,
                                    _col(row, "route_color"),
                                )

                        routes_count = _insert_batched(
                            conn,
                            "INSERT OR REPLACE INTO routes ("
                            "route_id, agency_id, route_short_name, route_short_name_folded, "
                            "route_long_name, route_long_name_folded, route_type, route_color"
                            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                            _route_rows(),
                            batch_size,
                        )
                    finally:
                        stream.close()

                # 4. trips.txt
                trips_count = 0
                if "trips.txt" in members:
                    reader, stream = _open_csv_member(
                        zf,
                        members["trips.txt"],
                        max_bytes=max_uncompressed,
                        total_counter=total_decompressed,
                        source=source,
                    )
                    try:
                        def _trip_rows() -> Any:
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
                                    _int_or_none(_col(row, "direction_id")),
                                )

                        trips_count = _insert_batched(
                            conn,
                            "INSERT OR REPLACE INTO trips ("
                            "trip_id, route_id, service_id, trip_headsign, trip_short_name, direction_id"
                            ") VALUES (?, ?, ?, ?, ?, ?)",
                            _trip_rows(),
                            batch_size,
                        )
                    finally:
                        stream.close()

                # 5. stop_times.txt
                stop_times_count = 0
                if "stop_times.txt" in members:
                    reader, stream = _open_csv_member(
                        zf,
                        members["stop_times.txt"],
                        max_bytes=max_uncompressed,
                        total_counter=total_decompressed,
                        source=source,
                    )
                    try:
                        def _stop_time_rows() -> Any:
                            for row in reader:
                                trip_id = _col(row, "trip_id")
                                stop_id = _col(row, "stop_id")
                                if not trip_id or not stop_id:
                                    continue
                                yield (
                                    trip_id,
                                    _int_or_zero(_col(row, "stop_sequence")),
                                    stop_id,
                                    parse_gtfs_time(_col(row, "arrival_time")),
                                    parse_gtfs_time(_col(row, "departure_time")),
                                    _col(row, "stop_headsign"),
                                    _int_or_none(_col(row, "pickup_type")),
                                    _int_or_none(_col(row, "drop_off_type")),
                                )

                        stop_times_count = _insert_batched(
                            conn,
                            "INSERT INTO stop_times ("
                            "trip_id, stop_sequence, stop_id, arrival_sec, departure_sec, "
                            "stop_headsign, pickup_type, drop_off_type"
                            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                            _stop_time_rows(),
                            batch_size,
                        )
                    finally:
                        stream.close()

                # 6. calendar.txt (optional, e.g. absent in Trenord)
                min_date: str | None = None
                max_date: str | None = None
                if "calendar.txt" in members:
                    reader, stream = _open_csv_member(
                        zf,
                        members["calendar.txt"],
                        max_bytes=max_uncompressed,
                        total_counter=total_decompressed,
                        source=source,
                    )
                    try:
                        def _calendar_rows() -> Any:
                            nonlocal min_date, max_date
                            for row in reader:
                                service_id = _col(row, "service_id")
                                if not service_id:
                                    continue
                                days = [_int_or_zero(_col(row, col)) for col in _WEEKDAY_COLUMNS]
                                start_d = _col(row, "start_date")
                                end_d = _col(row, "end_date")
                                if any(days):
                                    if _is_valid_ymd(start_d) and (min_date is None or start_d < min_date):
                                        min_date = start_d
                                    if _is_valid_ymd(end_d) and (max_date is None or end_d > max_date):
                                        max_date = end_d
                                yield (service_id, *days, start_d, end_d)

                        _insert_batched(
                            conn,
                            "INSERT OR REPLACE INTO calendar ("
                            "service_id, monday, tuesday, wednesday, thursday, friday, saturday, sunday, "
                            "start_date, end_date"
                            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                            _calendar_rows(),
                            batch_size,
                        )
                    finally:
                        stream.close()

                # 7. calendar_dates.txt
                if "calendar_dates.txt" in members:
                    reader, stream = _open_csv_member(
                        zf,
                        members["calendar_dates.txt"],
                        max_bytes=max_uncompressed,
                        total_counter=total_decompressed,
                        source=source,
                    )
                    try:
                        def _calendar_date_rows() -> Any:
                            nonlocal min_date, max_date
                            for row in reader:
                                service_id = _col(row, "service_id")
                                dt_str = _col(row, "date")
                                exc_type = _int_or_none(_col(row, "exception_type"))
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
                            _calendar_date_rows(),
                            batch_size,
                        )
                    finally:
                        stream.close()

                # 8. feed_info.txt
                if "feed_info.txt" in members:
                    reader, stream = _open_csv_member(
                        zf,
                        members["feed_info.txt"],
                        max_bytes=max_uncompressed,
                        total_counter=total_decompressed,
                        source=source,
                    )
                    try:
                        def _feed_info_rows() -> Any:
                            nonlocal feed_info_row
                            for row in reader:
                                entry = {
                                    "feed_publisher_name": _col(row, "feed_publisher_name"),
                                    "feed_publisher_url": _col(row, "feed_publisher_url"),
                                    "feed_lang": _col(row, "feed_lang"),
                                    "feed_start_date": _col(row, "feed_start_date"),
                                    "feed_end_date": _col(row, "feed_end_date"),
                                    "feed_version": _col(row, "feed_version"),
                                }
                                if not feed_info_row:
                                    feed_info_row = entry
                                yield (
                                    entry["feed_publisher_name"],
                                    entry["feed_publisher_url"],
                                    entry["feed_lang"],
                                    entry["feed_start_date"],
                                    entry["feed_end_date"],
                                    entry["feed_version"],
                                )

                        _insert_batched(
                            conn,
                            "INSERT INTO feed_info ("
                            "feed_publisher_name, feed_publisher_url, feed_lang, "
                            "feed_start_date, feed_end_date, feed_version"
                            ") VALUES (?, ?, ?, ?, ?, ?)",
                            _feed_info_rows(),
                            batch_size,
                        )
                    finally:
                        stream.close()

                # Fallback to feed_info dates only if neither calendar nor calendar_dates yielded bounds
                if min_date is None and _is_valid_ymd(feed_info_row.get("feed_start_date", "")):
                    min_date = feed_info_row["feed_start_date"]
                if max_date is None and _is_valid_ymd(feed_info_row.get("feed_end_date", "")):
                    max_date = feed_info_row["feed_end_date"]

                _create_indexes(conn)

                now_iso = datetime.now(UTC).isoformat()
                meta_dict: dict[str, str] = {
                    "schema_version": _SCHEMA_VERSION,
                    "feed_id": feed_id,
                    "checked_at": now_iso,
                    "downloaded_at": now_iso,
                    "etag": download_info.get("etag") or "",
                    "last_modified": download_info.get("last_modified") or "",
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
                conn.executemany(
                    "INSERT OR REPLACE INTO meta(key, value) VALUES (?, ?)",
                    list(meta_dict.items()),
                )
                conn.commit()
                conn.execute("PRAGMA synchronous=FULL")
                conn.close()
                conn = None

            os.replace(tmp_db_path, final_db_path)
            return meta_dict
        except UpstreamError:
            raise
        except (
            sqlite3.Error,
            OSError,
            zipfile.BadZipFile,
            zlib.error,
            csv.Error,
            EOFError,
            RuntimeError,
        ) as exc:
            raise UpstreamError(
                source=source,
                message=f"Failed to index GTFS archive for {feed_id!r}: {exc}",
            ) from exc
        finally:
            if conn is not None:
                try:
                    conn.close()
                except sqlite3.Error:
                    pass
            tmp_db_path.unlink(missing_ok=True)

    async def ensure_feed(self, feed_id: str, *, refresh: bool = False) -> dict[str, Any]:
        """Ensure the GTFS feed SQLite cache is present and fresh, downloading/indexing lazily."""
        spec = self._get_spec(feed_id)
        busone_hdrs: dict[str, str] = {}
        if spec.requires_busone:
            busone_hdrs = self.http.busone_headers()

        db_path = self._db_path(spec.feed_id)
        async with self._get_lock(spec.feed_id):
            existing_meta = await asyncio.to_thread(self._read_meta, db_path)
            compatible_meta = (
                existing_meta
                if existing_meta is not None and existing_meta.get("schema_version") == _SCHEMA_VERSION
                else None
            )
            if compatible_meta is not None and not refresh and self._is_fresh(compatible_meta):
                return self._format_feed_status(spec, compatible_meta)

            req_headers = dict(busone_hdrs)
            if compatible_meta is not None:
                if compatible_meta.get("etag"):
                    req_headers["If-None-Match"] = compatible_meta["etag"]
                if compatible_meta.get("last_modified"):
                    req_headers["If-Modified-Since"] = compatible_meta["last_modified"]

            tmp_zip = (
                self.http.config.cache_dir
                / f"{spec.feed_id}.{os.getpid()}.{uuid.uuid4().hex}.zip.tmp"
            )
            try:
                dl = await self.http.stream_to_file(
                    spec.url,
                    tmp_zip,
                    source=f"gtfs:{spec.feed_id}",
                    headers=req_headers or None,
                    max_bytes=self.MAX_COMPRESSED_BYTES,
                )
                if dl["status_code"] == 304:
                    if compatible_meta is None:
                        raise UpstreamError(
                            source=f"gtfs:{spec.feed_id}",
                            message=(
                                "Upstream returned HTTP 304 Not Modified without a compatible local cached DB."
                            ),
                            status_code=304,
                        )
                    updated_meta = await asyncio.to_thread(
                        self._touch_checked_at,
                        db_path,
                        dl.get("etag"),
                        dl.get("last_modified"),
                    )
                    return self._format_feed_status(spec, updated_meta)

                built_meta = await asyncio.to_thread(
                    self._build_sqlite_from_zip,
                    spec.feed_id,
                    tmp_zip,
                    db_path,
                    dl,
                )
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
                tmp_zip.unlink(missing_ok=True)

    def _search_sync(
        self,
        db_path: Path,
        kind: str,
        query: str | None,
        lat: float | None,
        lon: float | None,
        radius_km: float,
        limit: int,
    ) -> list[dict[str, Any]]:
        conn: sqlite3.Connection | None = None
        try:
            conn = _open_sqlite(db_path, readonly=True)
            conn.row_factory = sqlite3.Row
            q_raw = (query or "").strip()
            q_folded = fold_text(q_raw) if q_raw else ""

            if kind == "stops":
                sql = (
                    "SELECT stop_id, stop_code, stop_name, stop_name_folded, "
                    "stop_lat, stop_lon, location_type, parent_station, platform_code "
                    "FROM stops WHERE 1=1"
                )
                params: list[Any] = []
                if q_folded:
                    like_pat = f"%{_escape_like(q_folded)}%"
                    sql += (
                        " AND (stop_name_folded LIKE ? ESCAPE '\\' "
                        "OR stop_id = ? OR LOWER(stop_code) = LOWER(?))"
                    )
                    params.extend([like_pat, q_raw, q_raw])

                if lat is not None and lon is not None:
                    lat_delta = radius_km / 110.574
                    cos_lat = max(0.01, math.cos(math.radians(lat)))
                    lon_delta = radius_km / (111.320 * cos_lat)
                    sql += (
                        " AND stop_lat IS NOT NULL AND stop_lon IS NOT NULL "
                        "AND stop_lat BETWEEN ? AND ? AND stop_lon BETWEEN ? AND ?"
                    )
                    params.extend([lat - lat_delta, lat + lat_delta, lon - lon_delta, lon + lon_delta])

                rows = conn.execute(sql, params).fetchall()
                scored: list[tuple[Any, dict[str, Any]]] = []
                for row in rows:
                    dist: float | None = None
                    if lat is not None and lon is not None:
                        s_lat = row["stop_lat"]
                        s_lon = row["stop_lon"]
                        if s_lat is None or s_lon is None:
                            continue
                        dist = haversine_km(lat, lon, float(s_lat), float(s_lon))
                        if dist > radius_km:
                            continue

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

                    if dist is not None:
                        sort_key: Any = (dist, 0 if row["location_type"] == 1 else 1, row["stop_name"])
                    elif q_folded:
                        exact_id = 0 if row["stop_id"] == q_raw else 1
                        exact_name = 0 if row["stop_name_folded"] == q_folded else 1
                        is_parent = 0 if row["location_type"] == 1 else 1
                        prefix_match = 0 if row["stop_name_folded"].startswith(q_folded) else 1
                        sort_key = (
                            exact_id,
                            exact_name,
                            is_parent,
                            prefix_match,
                            len(row["stop_name"]),
                            row["stop_id"],
                        )
                    else:
                        sort_key = (0 if row["location_type"] == 1 else 1, row["stop_name"], row["stop_id"])
                    scored.append((sort_key, item))

                scored.sort(key=lambda pair: pair[0])
                return [item for _, item in scored[:limit]]

            # kind == "routes"
            sql = (
                "SELECT route_id, agency_id, route_short_name, route_short_name_folded, "
                "route_long_name, route_long_name_folded, route_type, route_color "
                "FROM routes WHERE 1=1"
            )
            params = []
            if q_folded:
                like_pat = f"%{_escape_like(q_folded)}%"
                sql += (
                    " AND (route_short_name_folded LIKE ? ESCAPE '\\' "
                    "OR route_long_name_folded LIKE ? ESCAPE '\\' "
                    "OR route_id = ?)"
                )
                params.extend([like_pat, like_pat, q_raw])

            rows = conn.execute(sql, params).fetchall()
            scored_routes: list[tuple[Any, dict[str, Any]]] = []
            for row in rows:
                r_type = row["route_type"]
                item = {
                    "route_id": row["route_id"],
                    "route_short_name": row["route_short_name"],
                    "route_long_name": row["route_long_name"],
                    "route_type": r_type,
                    "route_type_label": route_type_label(r_type),
                }
                if row["agency_id"]:
                    item["agency_id"] = row["agency_id"]
                if q_folded:
                    exact_short = 0 if row["route_short_name_folded"] == q_folded else 1
                    prefix_short = 0 if row["route_short_name_folded"].startswith(q_folded) else 1
                    sort_key = (exact_short, prefix_short, row["route_short_name"], row["route_long_name"])
                else:
                    sort_key = (row["route_short_name"], row["route_long_name"], row["route_id"])
                scored_routes.append((sort_key, item))

            scored_routes.sort(key=lambda pair: pair[0])
            return [item for _, item in scored_routes[:limit]]
        except sqlite3.Error as exc:
            raise UpstreamError(
                source="gtfs",
                message=f"Failed to query local GTFS SQLite cache ({db_path.name}): {exc}",
                hint="Retry with refresh=True to rebuild the local GTFS cache.",
            ) from exc
        finally:
            if conn is not None:
                try:
                    conn.close()
                except sqlite3.Error:
                    pass

    async def search(
        self,
        feed_id: str,
        *,
        kind: str = "stops",
        query: str | None = None,
        lat: float | None = None,
        lon: float | None = None,
        radius_km: float = 1.0,
        limit: int = 20,
        refresh: bool = False,
    ) -> dict[str, Any]:
        """Search stops or routes in a locally indexed GTFS feed (lazy-downloading on demand)."""
        norm_kind = kind.strip().lower()
        if norm_kind not in ("stops", "routes"):
            raise UpstreamError(
                source="gtfs",
                message=f"Invalid search kind {kind!r}. Expected 'stops' or 'routes'.",
            )
        if (lat is None) != (lon is None):
            raise UpstreamError(
                source="gtfs",
                message="Both lat and lon must be provided together for proximity search.",
            )
        if radius_km <= 0:
            raise UpstreamError(source="gtfs", message=f"radius_km must be > 0, got {radius_km}.")
        capped_limit = max(1, min(limit, 100))

        feed_meta = await self.ensure_feed(feed_id, refresh=refresh)
        spec = self._get_spec(feed_id)
        db_path = self._db_path(spec.feed_id)

        results = await asyncio.to_thread(
            self._search_sync,
            db_path,
            norm_kind,
            query,
            lat,
            lon,
            radius_km,
            capped_limit,
        )
        response: dict[str, Any] = {
            "feed_id": spec.feed_id,
            "feed_name": spec.name,
            "kind": norm_kind,
            "query": query,
            "count": len(results),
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
    ) -> tuple[sqlite3.Row, list[dict[str, Any]]]:
        """Resolve stop by: (1) exact stop_id, (2) exact folded stop_name, (3) substring stop_name."""
        raw = stop_query.strip()
        folded = fold_text(raw)

        # 1. Exact stop_id match
        row = conn.execute(
            "SELECT stop_id, stop_code, stop_name, stop_name_folded, "
            "stop_lat, stop_lon, location_type, parent_station, platform_code "
            "FROM stops WHERE stop_id = ?",
            (raw,),
        ).fetchone()
        if row is not None:
            return row, []

        # 2. Exact case-insensitive / accent-folded stop_name match (preferring location_type=1)
        exact_rows = conn.execute(
            "SELECT stop_id, stop_code, stop_name, stop_name_folded, "
            "stop_lat, stop_lon, location_type, parent_station, platform_code "
            "FROM stops WHERE stop_name_folded = ? "
            "ORDER BY (location_type = 1) DESC, (parent_station = '' OR parent_station IS NULL) DESC, stop_id ASC",
            (folded,),
        ).fetchall()
        if exact_rows:
            top = exact_rows[0]
            candidates = self._build_candidate_stops(exact_rows, top["stop_id"])
            return top, candidates

        # 3. Substring stop_name match (preferring location_type=1, then prefix match)
        like_pat = f"%{_escape_like(folded)}%"
        sub_rows = conn.execute(
            "SELECT stop_id, stop_code, stop_name, stop_name_folded, "
            "stop_lat, stop_lon, location_type, parent_station, platform_code "
            "FROM stops WHERE stop_name_folded LIKE ? ESCAPE '\\'",
            (like_pat,),
        ).fetchall()
        if sub_rows:
            sub_rows_sorted = sorted(
                sub_rows,
                key=lambda r: (
                    0 if r["location_type"] == 1 else 1,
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
            source="gtfs",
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
        ymd = service_date.strftime("%Y%m%d")
        weekday_col = _WEEKDAY_COLUMNS[service_date.weekday()]
        active: set[str] = {
            row[0]
            for row in conn.execute(
                f"SELECT service_id FROM calendar "
                f"WHERE {weekday_col} = 1 AND start_date <= ? AND end_date >= ?",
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

    def _ephemeris_sync(
        self,
        db_path: Path,
        stop_query: str,
        target_date: date,
        start_sec: int,
        end_sec: int,
        route_short_name: str | None,
        limit: int,
    ) -> dict[str, Any]:
        conn: sqlite3.Connection | None = None
        try:
            conn = _open_sqlite(db_path, readonly=True)
            conn.row_factory = sqlite3.Row
            matched_stop, candidate_stops = self._resolve_stop_sync(conn, stop_query)
            matched_id = matched_stop["stop_id"]

            # Parent station expansion: include all child stops with parent_station = matched_id
            child_ids = [
                r[0]
                for r in conn.execute(
                    "SELECT stop_id FROM stops WHERE parent_station = ?",
                    (matched_id,),
                ).fetchall()
            ]
            expanded_stop_ids = sorted({matched_id, *child_ids})

            # Build (service_date, min_dep_sec, max_dep_sec) slices
            cross_midnight = end_sec < start_sec
            d_prev = target_date - timedelta(days=1)
            d_next = target_date + timedelta(days=1)
            if not cross_midnight:
                slices: list[tuple[date, int, int]] = [
                    (target_date, start_sec, end_sec),
                    (d_prev, start_sec + 86400, end_sec + 86400),
                ]
            else:
                slices = [
                    (target_date, start_sec, 86400 + end_sec),
                    (d_next, 0, end_sec),
                    (d_prev, start_sec + 86400, 172800 + end_sec),
                ]

            route_filter_folded = (
                fold_text(route_short_name)
                if route_short_name and route_short_name.strip()
                else None
            )
            seen_keys: set[tuple[str, str, int]] = set()
            collected: list[tuple[datetime, str, str, int, dict[str, Any]]] = []

            for svc_date, min_sec, max_sec in slices:
                active_services = self._active_services_sync(conn, svc_date)
                if not active_services:
                    continue
                svc_date_iso = svc_date.isoformat()

                # Chunk expanded_stop_ids to stay far below SQLite parameter limits
                for i in range(0, len(expanded_stop_ids), 500):
                    chunk = expanded_stop_ids[i : i + 500]
                    placeholders = ",".join("?" for _ in chunk)
                    sql = (
                        "SELECT st.trip_id, st.stop_sequence, st.stop_id, st.arrival_sec, "
                        "st.departure_sec, st.stop_headsign, "
                        "t.service_id, t.route_id, t.trip_headsign, t.trip_short_name, t.direction_id, "
                        "r.route_short_name, r.route_short_name_folded, r.route_long_name, r.route_type, "
                        "s.stop_name, s.platform_code "
                        "FROM stop_times st "
                        "JOIN trips t ON t.trip_id = st.trip_id "
                        "JOIN routes r ON r.route_id = t.route_id "
                        "JOIN stops s ON s.stop_id = st.stop_id "
                        f"WHERE st.stop_id IN ({placeholders}) "
                        "AND st.departure_sec BETWEEN ? AND ?"
                    )
                    params: list[Any] = [*chunk, min_sec, max_sec]
                    if route_filter_folded is not None:
                        sql += " AND r.route_short_name_folded = ?"
                        params.append(route_filter_folded)

                    for row in conn.execute(sql, params):
                        if row["service_id"] not in active_services:
                            continue
                        dedup_key = (svc_date_iso, row["trip_id"], row["stop_sequence"])
                        if dedup_key in seen_keys:
                            continue
                        seen_keys.add(dedup_key)

                        dep_sec = int(row["departure_sec"])
                        arr_sec = row["arrival_sec"]
                        wall_dt = _wall_clock_dt(svc_date, dep_sec)
                        arr_wall_time = (
                            _wall_clock_dt(svc_date, int(arr_sec)).strftime("%H:%M:%S")
                            if arr_sec is not None
                            else None
                        )
                        headsign = row["stop_headsign"] or row["trip_headsign"] or ""
                        dep_item: dict[str, Any] = {
                            "departure_time": wall_dt.strftime("%H:%M:%S"),
                            "departure_datetime": wall_dt.isoformat(),
                            "gtfs_departure_time": format_gtfs_seconds(dep_sec),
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
                            "stop_id": row["stop_id"],
                            "stop_name": row["stop_name"],
                            "stop_sequence": row["stop_sequence"],
                        }
                        if row["trip_short_name"]:
                            dep_item["trip_short_name"] = row["trip_short_name"]
                        if row["platform_code"]:
                            dep_item["platform_code"] = row["platform_code"]

                        collected.append(
                            (
                                wall_dt,
                                row["route_short_name"] or "",
                                row["trip_id"],
                                int(row["stop_sequence"]),
                                dep_item,
                            )
                        )

            collected.sort(key=lambda entry: (entry[0], entry[1], entry[2], entry[3]))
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
                "cross_midnight": cross_midnight,
            }
            if candidate_stops:
                result["candidate_stops"] = candidate_stops
            return result
        except sqlite3.Error as exc:
            raise UpstreamError(
                source="gtfs",
                message=f"Failed to query local GTFS SQLite cache ({db_path.name}): {exc}",
                hint="Retry with refresh=True to rebuild the local GTFS cache.",
            ) from exc
        finally:
            if conn is not None:
                try:
                    conn.close()
                except sqlite3.Error:
                    pass

    async def stop_ephemeris(
        self,
        feed_id: str,
        stop: str,
        *,
        date: str | None = None,
        start_time: str | None = None,
        end_time: str | None = None,
        route_short_name: str | None = None,
        limit: int = 30,
        refresh: bool = False,
    ) -> dict[str, Any]:
        """Compute scheduled departures at a stop with full GTFS calendar & overnight support."""
        if not stop or not stop.strip():
            raise UpstreamError(source="gtfs", message="stop must be a non-empty stop_id or stop_name.")
        capped_limit = max(1, min(limit, 200))
        normalized_route = (
            route_short_name.strip()
            if route_short_name is not None and route_short_name.strip()
            else None
        )

        now = rome_now()
        target_date = _parse_query_date(date) if date is not None else now.date()
        start_sec = (
            _parse_clock_time(start_time, field_name="start_time")
            if start_time is not None
            else now.hour * 3600 + now.minute * 60
        )
        end_sec = (
            _parse_clock_time(end_time, field_name="end_time")
            if end_time is not None
            else (start_sec + 2 * 3600) % 86400
        )

        feed_meta = await self.ensure_feed(feed_id, refresh=refresh)
        spec = self._get_spec(feed_id)
        db_path = self._db_path(spec.feed_id)

        computed = await asyncio.to_thread(
            self._ephemeris_sync,
            db_path,
            stop,
            target_date,
            start_sec,
            end_sec,
            normalized_route,
            capped_limit,
        )

        departures = computed["departures"]
        response: dict[str, Any] = {
            "feed_id": spec.feed_id,
            "feed_name": spec.name,
            "stop": computed["stop"],
            "date": target_date.isoformat(),
            "window": {
                "start_time": _format_hhmm(start_sec),
                "end_time": _format_hhmm(end_sec),
                "cross_midnight": computed["cross_midnight"],
            },
            "route_filter": normalized_route,
            "count": len(departures),
            "departures": departures,
            "min_date": feed_meta.get("min_date"),
            "max_date": feed_meta.get("max_date"),
            "attribution": spec.attribution,
        }
        if "candidate_stops" in computed:
            response["candidate_stops"] = computed["candidate_stops"]

        target_ymd = target_date.strftime("%Y%m%d")
        min_ymd = feed_meta.get("min_date")
        max_ymd = feed_meta.get("max_date")
        if (min_ymd and target_ymd < min_ymd) or (max_ymd and target_ymd > max_ymd):
            response["date_out_of_range_warning"] = (
                f"Requested date {target_date.isoformat()} is outside feed calendar bounds "
                f"[{_format_ymd_iso(min_ymd) or '?'} .. {_format_ymd_iso(max_ymd) or '?'}]."
            )

        if "stale_cache_warning" in feed_meta:
            response["stale_cache_warning"] = feed_meta["stale_cache_warning"]

        return response


__all__ = [
    "GtfsEngine",
    "WHITELISTED_FILES",
    "format_gtfs_seconds",
    "parse_gtfs_time",
    "route_type_label",
]
