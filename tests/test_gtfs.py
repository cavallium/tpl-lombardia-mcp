"""Unit tests for the lazy local GTFS static & ephemeris engine (zero network calls)."""

from __future__ import annotations

import asyncio
import io
import json
import sqlite3
import zipfile
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest

from tpl_lombardia_mcp.config import GTFS_FEEDS, ROME_TZ, Config
from tpl_lombardia_mcp.gtfs import (
    GtfsEngine,
    _acquire_file_lock,
    _format_ymd,
    _format_ymd_iso,
    _open_csv_member,
    _open_sqlite,
    _select_whitelisted_members,
    _wall_clock_dt,
    _wall_time_utc,
    format_gtfs_seconds,
    parse_gtfs_time,
    route_type_label,
)
from tpl_lombardia_mcp.http_client import HttpClient, UpstreamError


def _make_zip_bytes(files: dict[str, str | bytes]) -> bytes:
    """Create an in-memory ZIP archive from filename -> content mapping."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, content in files.items():
            data = content.encode("utf-8") if isinstance(content, str) else content
            zf.writestr(name, data)
    return buf.getvalue()


def _sample_atm_like_zip(*, with_bom: bool = False, include_shapes: bool = True) -> bytes:
    """Build a synthetic ATM-style GTFS ZIP with calendar + calendar_dates, parent stations, overnight trips."""
    prefix = "\ufeff" if with_bom else ""
    files: dict[str, str] = {
        "agency.txt": (
            f"{prefix}agency_id,agency_name,agency_url,agency_timezone\nATM,ATM Milano,https://www.atm.it,Europe/Rome\n"
        ),
        "feed_info.txt": (
            f"{prefix}feed_publisher_name,feed_publisher_url,feed_lang,feed_start_date,feed_version\n"
            "AMAT_Milan_feed,http://www.amat-mi.it,it,20261201,426\n"
        ),
        "stops.txt": (
            f"{prefix}stop_id,stop_code,stop_name,stop_lat,stop_lon,location_type,parent_station,platform_code\n"
            "ST_CENTRALE,100,Milano Centrale,45.4859,9.2043,1,,\n"
            "ST_CENTRALE_P1,101,Milano Centrale M2,45.4858,9.2041,0,ST_CENTRALE,Binario 1\n"
            "ST_CENTRALE_P2,102,Milano Centrale M3,45.4860,9.2045,0,ST_CENTRALE,Binario 2\n"
            "ST_CENTRALE_BUS,103,Milano Centrale Piazza Duca,45.4852,9.2049,0,,\n"
            "ST_DUOMO,200,Duomo M1 M3,45.4642,9.1900,0,,\n"
            "ST_CADORNA,300,Cadorna FN M1 M2,45.4682,9.1763,0,,\n"
            "ST_CITTA,400,Città Studi,45.4781,9.2275,0,,\n"
        ),
        "routes.txt": (
            f"{prefix}route_id,agency_id,route_short_name,route_long_name,route_type,route_color\n"
            "R_M2,ATM,M2,Abbiategrasso/Assago - Gessate/Cologno,1,008000\n"
            "R_M3,ATM,M3,San Donato - Comasina,1,FFD700\n"
            "R_N25,ATM,N25,Centrale - Cadorna Notturna,3,0000FF\n"
            "R_T1,ATM,1,Greco - Roserio,0,FFA500\n"
        ),
        # Calendar: S_WEEKDAY runs Mon-Fri 20261201..20270104; S_SAT runs Sat 20261201..20270104
        "calendar.txt": (
            f"{prefix}service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
            "S_WEEKDAY,1,1,1,1,1,0,0,20261201,20270104\n"
            "S_SAT,0,0,0,0,0,1,0,20261201,20270104\n"
        ),
        # Calendar dates:
        # 2026-12-25 (Friday) removes S_WEEKDAY (type 2) and adds S_HOLIDAY (type 1)
        # 2027-01-06 adds S_HOLIDAY (extends max_date to 20270106!)
        "calendar_dates.txt": (
            f"{prefix}service_id,date,exception_type\n"
            "S_WEEKDAY,20261225,2\n"
            "S_HOLIDAY,20261225,1\n"
            "S_HOLIDAY,20270106,1\n"
        ),
        "trips.txt": (
            f"{prefix}route_id,service_id,trip_id,trip_headsign,trip_short_name,direction_id\n"
            "R_M2,S_WEEKDAY,T_M2_MORNING,Gessate,M2-1,0\n"
            "R_M3,S_WEEKDAY,T_M3_MORNING,Comasina,M3-1,0\n"
            "R_M2,S_HOLIDAY,T_M2_HOLIDAY,Assago,M2-H,1\n"
            "R_N25,S_WEEKDAY,T_N25_LATE,Cadorna,N25-1,0\n"
            "R_N25,S_WEEKDAY,T_N25_POSTMID,Cadorna,N25-2,0\n"
            "R_N25,S_SAT,T_N25_EARLY_SAT,Duomo,N25-S,0\n"
            "R_M2,S_WEEKDAY,T_M2_BLANK,Gessate,M2-B,0\n"
        ),
        "stop_times.txt": (
            f"{prefix}trip_id,arrival_time,departure_time,stop_id,stop_sequence,stop_headsign\n"
            # H:MM:SS single-digit hour test
            "T_M2_MORNING,8:05:00,8:06:00,ST_CENTRALE_P1,1,\n"
            "T_M2_MORNING,8:15:00,8:16:00,ST_DUOMO,2,\n"
            # Child platform 2 on same parent station
            "T_M3_MORNING,08:10:00,08:11:00,ST_CENTRALE_P2,1,\n"
            # Holiday-only trip
            "T_M2_HOLIDAY,09:00:00,09:01:00,ST_CENTRALE_P1,1,\n"
            # Late night 23:45 on weekday
            "T_N25_LATE,23:44:00,23:45:00,ST_CENTRALE_P1,1,\n"
            # Overnight >=24:00:00 (24:20:00 = 00:20 next morning) filed on weekday service day
            "T_N25_POSTMID,24:19:00,24:20:00,ST_CENTRALE_P1,1,\n"
            # Early morning 00:35:00 filed on Saturday service day (2026-12-19)
            "T_N25_EARLY_SAT,00:34:00,00:35:00,ST_CENTRALE_P2,1,\n"
            # Blank non-timepoint row must be tolerated cleanly (stored as NULL)
            "T_M2_BLANK,,,ST_CENTRALE_P1,1,\n"
            "T_M2_BLANK,08:30:00,08:30:00,ST_DUOMO,2,\n"
        ),
    }
    if include_shapes:
        files["shapes.txt"] = (
            "shape_id,shape_pt_lat,shape_pt_lon,shape_pt_sequence\nSH1,45.4859,9.2043,1\nSH1,45.4642,9.1900,2\n"
        )
    return _make_zip_bytes(files)


def _sample_trenord_no_calendar_zip() -> bytes:
    """Build a synthetic Trenord-style GTFS ZIP with NO calendar.txt (calendar_dates.txt only) + no feed dates."""
    files = {
        "agency.txt": "agency_id,agency_name,agency_url,agency_timezone\n1,Trenord,https://trenord.it,Europe/Rome\n",
        "feed_info.txt": "feed_publisher_name,feed_publisher_url,feed_lang\nTrenord,https://trenord.it,it-IT\n",
        "stops.txt": (
            "stop_id,stop_name,stop_lat,stop_lon,location_type,parent_station\n"
            "S01700,Milano Centrale,45.4859,9.2043,0,\n"
            "S01500,Bergamo,45.6908,9.6754,0,\n"
        ),
        "routes.txt": (
            "route_id,agency_id,route_short_name,route_long_name,route_type\nRE2,1,RE2,Bergamo-Pioltello-Milano,2\n"
        ),
        "calendar_dates.txt": (
            "service_id,date,exception_type\nSVC_1,20261213,1\nSVC_1,20261224,1\nSVC_1,20271211,1\n"
        ),
        "trips.txt": ("route_id,service_id,trip_id,trip_headsign,direction_id\nRE2,SVC_1,T_RE2_1,Bergamo,0\n"),
        "stop_times.txt": (
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
            "T_RE2_1,08:05:00,08:05:00,S01700,1\n"
            "T_RE2_1,08:53:00,08:53:00,S01500,2\n"
        ),
    }
    return _make_zip_bytes(files)


def _sample_italo_extended_route_type_zip() -> bytes:
    """Build a synthetic Italo-style GTFS ZIP with extended route_type=101 (High Speed Rail)."""
    files = {
        "agency.txt": "agency_id,agency_name,agency_url,agency_timezone\nITALO,Italo,https://italotreno.it,Europe/Rome\n",
        "stops.txt": (
            "stop_id,stop_name,stop_lat,stop_lon,location_type,parent_station\n"
            "MI_CEN,Milano Centrale,45.4859,9.2043,0,\n"
            "RM_TER,Roma Termini,41.9009,12.5020,0,\n"
        ),
        "routes.txt": (
            "route_id,agency_id,route_short_name,route_long_name,route_type\n"
            "IT9901,ITALO,AV 9901,Milano Centrale - Roma Termini,101\n"
        ),
        "calendar.txt": (
            "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
            "DAILY,1,1,1,1,1,1,1,20261222,20270612\n"
        ),
        "trips.txt": (
            "route_id,service_id,trip_id,trip_headsign,direction_id\nIT9901,DAILY,TRIP_9901,Roma Termini,0\n"
        ),
        "stop_times.txt": (
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
            "TRIP_9901,09:00:00,09:00:00,MI_CEN,1\n"
            "TRIP_9901,12:10:00,12:10:00,RM_TER,2\n"
        ),
    }
    return _make_zip_bytes(files)


def _make_engine(
    tmp_path: Path,
    handler: Any,
    *,
    enable_busone: bool = True,
    gtfs_ttl_hours: float = 24.0,
) -> tuple[GtfsEngine, HttpClient]:
    cfg = Config(
        cache_dir=tmp_path / "gtfs_cache",
        enable_busone=enable_busone,
        gtfs_ttl_hours=gtfs_ttl_hours,
    )
    async_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    http = HttpClient(cfg, client=async_client)
    return GtfsEngine(http), http


def test_parse_gtfs_time_and_route_type_helpers() -> None:
    assert parse_gtfs_time("8:05:00") == 8 * 3600 + 5 * 60
    assert parse_gtfs_time("08:05:00") == 8 * 3600 + 5 * 60
    assert parse_gtfs_time("25:30:15") == 25 * 3600 + 30 * 60 + 15
    assert parse_gtfs_time("") is None
    assert parse_gtfs_time("   ") is None
    assert parse_gtfs_time(None) is None
    assert parse_gtfs_time("invalid") is None
    assert parse_gtfs_time("12:65:00") is None

    assert format_gtfs_seconds(25 * 3600 + 5 * 60) == "25:05:00"
    assert format_gtfs_seconds(None) is None

    assert route_type_label(0) == "tram"
    assert route_type_label(1) == "metro"
    assert route_type_label(2) == "rail"
    assert route_type_label(3) == "bus"
    assert route_type_label(101) == "high_speed_rail"


@pytest.mark.asyncio
async def test_ensure_feed_downloads_indexes_sqlite_safely_and_ignores_shapes(tmp_path: Path) -> None:
    zip_data = _sample_atm_like_zip(with_bom=True, include_shapes=True)
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        assert str(request.url) == GTFS_FEEDS["atm"].url
        return httpx.Response(
            200,
            content=zip_data,
            headers={"ETag": '"atm-v1"', "Last-Modified": "Tue, 01 Dec 2026 22:00:20 GMT"},
        )

    engine, http = _make_engine(tmp_path, handler)
    try:
        meta = await engine.ensure_feed("atm")
        assert calls == 1
        assert meta["feed_id"] == "atm"
        assert meta["cached"] is True
        assert meta["min_date"] == "20261201"
        assert meta["max_date"] == "20270106"  # Computed from calendar + calendar_dates!
        assert meta["routes_count"] == 4
        assert meta["stops_count"] == 7
        assert meta["trips_count"] == 7

        # Second call within TTL hits local cache without any HTTP request
        meta2 = await engine.ensure_feed("atm")
        assert calls == 1
        assert meta2["feed_id"] == "atm"

        # Verify SQLite safety: journal_mode=DELETE, no WAL/SHM, no leftover tmp files,
        # shapes ignored, and targeted indexes created (NO stop_times(trip_id) index!)
        db_path = http.config.cache_dir / "atm.sqlite"
        assert db_path.exists()
        leftovers = {p.name for p in http.config.cache_dir.iterdir()}
        assert leftovers == {"atm.sqlite", "atm.sqlite.meta.json", "atm.sqlite.lock"}

        conn = sqlite3.connect(str(db_path))
        try:
            journal_mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
            assert journal_mode.lower() == "delete"

            tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            assert "shapes" not in tables
            assert "agency" not in tables
            assert "feed_info" not in tables
            assert tables == {"meta", "stops", "routes", "trips", "stop_times", "calendar", "calendar_dates"}

            meta_rows = dict(conn.execute("SELECT key, value FROM meta").fetchall())
            assert meta_rows["schema_version"] == "2"
            assert meta_rows["feed_version"] == "426"
            assert "ATM Milano" in meta_rows["agencies_json"]

            indexes = {
                row[0]: row[1]
                for row in conn.execute(
                    "SELECT name, sql FROM sqlite_master WHERE type='index' AND sql IS NOT NULL"
                ).fetchall()
            }
            assert set(indexes) == {
                "idx_stops_name_folded",
                "idx_stops_code",
                "idx_stops_parent",
                "idx_routes_short_name_folded",
                "idx_routes_id_folded",
                "idx_calendar_dates_date",
                "idx_stop_times_stop_dep",
            }
            index_sql_all = " ".join(indexes.values()).lower()
            assert (
                "stop_times(stop_id, departure_sec)" in index_sql_all
                or "stop_times (stop_id, departure_sec)" in index_sql_all
            )
            # Ensure NO unused indexes exist
            assert "stop_times(trip_id)" not in index_sql_all
            assert "stop_times (trip_id)" not in index_sql_all

            # Verify UTF-8 BOM stripped properly (stop_id column populated)
            stop_ids = {r[0] for r in conn.execute("SELECT stop_id FROM stops").fetchall()}
            assert "ST_CENTRALE" in stop_ids

            # Verify blank stop_times row stored as NULL without crashing
            blank_row = conn.execute(
                "SELECT arrival_sec, departure_sec FROM stop_times WHERE trip_id='T_M2_BLANK' AND stop_sequence=1"
            ).fetchone()
            assert blank_row == (None, None)
        finally:
            conn.close()
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_ensure_feed_304_not_modified_updates_checked_at_without_reindexing(tmp_path: Path) -> None:
    zip_data = _sample_atm_like_zip()
    requests_seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests_seen.append(request)
        if len(requests_seen) == 1:
            return httpx.Response(
                200,
                content=zip_data,
                headers={"ETag": '"etag-123"', "Last-Modified": "Tue, 01 Dec 2026 22:00:20 GMT"},
            )
        assert request.headers.get("if-none-match") == '"etag-123"'
        assert request.headers.get("if-modified-since") == "Tue, 01 Dec 2026 22:00:20 GMT"
        return httpx.Response(304)

    engine, http = _make_engine(tmp_path, handler, gtfs_ttl_hours=24.0)
    try:
        meta1 = await engine.ensure_feed("atm")
        db_path = http.config.cache_dir / "atm.sqlite"
        sidecar_path = http.config.cache_dir / "atm.sqlite.meta.json"
        stat_before = db_path.stat()

        # Backdate checked_at in the JSON sidecar (never modifying atm.sqlite!) to force TTL expiry
        old_ts = (datetime.now(ROME_TZ) - timedelta(hours=48)).isoformat()
        sidecar_data = json.loads(sidecar_path.read_text(encoding="utf-8"))
        sidecar_data["checked_at"] = old_ts
        sidecar_path.write_text(json.dumps(sidecar_data), encoding="utf-8")

        meta2 = await engine.ensure_feed("atm")
        assert len(requests_seen) == 2
        stat_after = db_path.stat()
        assert stat_after.st_ino == stat_before.st_ino  # Same SQLite file, not rebuilt!
        assert stat_after.st_mtime_ns == stat_before.st_mtime_ns  # SQLite file never opened RW / never touched!
        assert not (http.config.cache_dir / "atm.sqlite-journal").exists()
        assert meta2["checked_at"] != old_ts
        assert meta2["downloaded_at"] == meta1["downloaded_at"]

        updated_sidecar = json.loads(sidecar_path.read_text(encoding="utf-8"))
        assert updated_sidecar["checked_at"] == meta2["checked_at"]
        assert updated_sidecar["downloaded_at"] == meta1["downloaded_at"]

        # Subsequent call is fresh again -> no 3rd HTTP request
        await engine.ensure_feed("atm")
        assert len(requests_seen) == 2
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_stale_cache_fallback_on_ttl_refresh_error(tmp_path: Path) -> None:
    zip_data = _sample_atm_like_zip()
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(200, content=zip_data)
        return httpx.Response(503)

    engine, http = _make_engine(tmp_path, handler, gtfs_ttl_hours=24.0)
    try:
        await engine.ensure_feed("atm")
        sidecar_path = http.config.cache_dir / "atm.sqlite.meta.json"
        old_ts = (datetime.now(ROME_TZ) - timedelta(hours=48)).isoformat()
        sidecar_data = json.loads(sidecar_path.read_text(encoding="utf-8"))
        sidecar_data["checked_at"] = old_ts
        sidecar_path.write_text(json.dumps(sidecar_data), encoding="utf-8")

        # TTL refresh with refresh=False falls back to cached DB with stale_cache_warning
        meta = await engine.ensure_feed("atm", refresh=False)
        assert calls == 2
        assert "stale_cache_warning" in meta
        assert "503" in meta["stale_cache_warning"]

        # Explicit refresh=True raises UpstreamError instead of silently falling back
        with pytest.raises(UpstreamError):
            await engine.ensure_feed("atm", refresh=True)
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_zip_bomb_protection_header_and_stream_enforcement(tmp_path: Path) -> None:
    # Create a valid ZIP whose uncompressed stop_times.txt is ~10 KB
    big_rows = ["trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"] + [
        f"T1,08:00:00,08:00:00,S1,{i}\n" for i in range(400)
    ]
    zip_data = _make_zip_bytes(
        {
            "stops.txt": "stop_id,stop_name,stop_lat,stop_lon\nS1,Stop 1,45.4,9.2\n",
            "routes.txt": "route_id,route_short_name,route_long_name,route_type\nR1,1,Line 1,3\n",
            "trips.txt": "route_id,service_id,trip_id\nR1,SV1,T1\n",
            "stop_times.txt": "".join(big_rows),
        }
    )

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=zip_data)

    engine, http = _make_engine(tmp_path, handler)
    engine.MAX_UNCOMPRESSED_BYTES = 2048  # Small cap for fast unit test
    try:
        with pytest.raises(UpstreamError) as exc_info:
            await engine.ensure_feed("atm")
        assert "uncompressed" in exc_info.value.message.lower() or "size" in exc_info.value.message.lower()

        # Ensure zero leftover temp files or corrupt final DB (only persistent lock file allowed)
        if http.config.cache_dir.exists():
            assert [p.name for p in http.config.cache_dir.iterdir() if not p.name.endswith(".lock")] == []
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_zip_bomb_spoofed_header_stream_byte_counter(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Even if ZipInfo.file_size is spoofed to 1 byte, actual streamed byte counter aborts."""
    big_rows = ["trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"] + [
        f"T1,08:00:00,08:00:00,S1,{i}\n" for i in range(300)
    ]
    zip_data = _make_zip_bytes(
        {
            "stops.txt": "stop_id,stop_name,stop_lat,stop_lon\nS1,Stop 1,45.4,9.2\n",
            "routes.txt": "route_id,route_short_name,route_long_name,route_type\nR1,1,Line 1,3\n",
            "trips.txt": "route_id,service_id,trip_id\nR1,SV1,T1\n",
            "stop_times.txt": "".join(big_rows),
        }
    )

    real_infolist = zipfile.ZipFile.infolist

    def spoofed_infolist(self: zipfile.ZipFile) -> list[zipfile.ZipInfo]:
        infos = real_infolist(self)
        for info in infos:
            info.file_size = 1  # Spoof tiny declared size!
        return infos

    monkeypatch.setattr(zipfile.ZipFile, "infolist", spoofed_infolist)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=zip_data)

    engine, http = _make_engine(tmp_path, handler)
    engine.MAX_UNCOMPRESSED_BYTES = 2048
    try:
        with pytest.raises(UpstreamError):
            await engine.ensure_feed("atm")
        if http.config.cache_dir.exists():
            assert [p.name for p in http.config.cache_dir.iterdir() if not p.name.endswith(".lock")] == []
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_busone_gating_and_headers_and_extended_route_type(tmp_path: Path) -> None:
    italo_zip = _sample_italo_extended_route_type_zip()
    captured_headers: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured_headers.update({k.lower(): v for k, v in request.headers.items()})
        return httpx.Response(200, content=italo_zip)

    # 1) Disabled BusOne raises clean UpstreamError without touching network
    engine_disabled, http_disabled = _make_engine(tmp_path / "d", handler, enable_busone=False)
    try:
        statuses = engine_disabled.list_feeds_status()
        status_map = {s["feed_id"]: s for s in statuses}
        assert status_map["atm"]["enabled"] is True
        assert status_map["italo"]["enabled"] is False
        assert status_map["italo"]["cached"] is False

        with pytest.raises(UpstreamError) as exc_info:
            await engine_disabled.ensure_feed("italo")
        assert exc_info.value.source == "busone"
        assert captured_headers == {}
    finally:
        await http_disabled.aclose()

    # 2) Enabled BusOne sends X-BusOne-Client & X-BusOne-Use: personal and preserves route_type=101
    engine_enabled, http_enabled = _make_engine(tmp_path / "e", handler, enable_busone=True)
    try:
        res = await engine_enabled.search("italo", kind="routes", query="AV 9901")
        assert captured_headers.get("x-busone-use") == "personal"
        assert "tpl-lombardia-mcp" in captured_headers.get("x-busone-client", "")
        assert res["count"] == 1
        assert res["results"][0]["route_type"] == 101
        assert res["results"][0]["route_type_label"] == "high_speed_rail"
        assert "BusOne" in res["attribution"]
    finally:
        await http_enabled.aclose()


@pytest.mark.asyncio
async def test_unknown_feed_id_raises_value_error(tmp_path: Path) -> None:
    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(500))
    try:
        with pytest.raises(ValueError, match="Unknown GTFS feed_id"):
            await engine.ensure_feed("nonexistent")
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_search_stops_accent_folded_and_proximity_and_routes(tmp_path: Path) -> None:
    zip_data = _sample_atm_like_zip()
    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(200, content=zip_data))
    try:
        # Accent-folded substring search: "citta" matches "Città Studi"
        res_accent = await engine.search("atm", kind="stops", query="citta")
        assert res_accent["count"] == 1
        assert res_accent["results"][0]["stop_id"] == "ST_CITTA"

        # Proximity search near Duomo (45.4642, 9.1900) within 1.5 km
        res_geo = await engine.search("atm", kind="stops", lat=45.4642, lon=9.1900, radius_km=1.5)
        stop_ids = [s["stop_id"] for s in res_geo["results"]]
        assert stop_ids[0] == "ST_DUOMO"
        assert "ST_CADORNA" in stop_ids
        assert "ST_CENTRALE" not in stop_ids  # ~2.7 km away
        assert res_geo["results"][0]["distance_km"] == 0.0

        # Route search by short/long name
        res_routes = await engine.search("atm", kind="routes", query="Gessate")
        assert res_routes["count"] == 1
        assert res_routes["results"][0]["route_short_name"] == "M2"
        assert res_routes["results"][0]["route_type"] == 1
        assert res_routes["results"][0]["route_type_label"] == "metro"
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_ephemeris_parent_station_expansion_calendar_and_disambiguation(tmp_path: Path) -> None:
    zip_data = _sample_atm_like_zip()
    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(200, content=zip_data))
    try:
        # 1) Querying parent station "Milano Centrale" on a weekday (2026-12-18 = Friday):
        #    expands to ST_CENTRALE_P1 (M2 at 08:06) and ST_CENTRALE_P2 (M3 at 08:11)
        ep = await engine.stop_ephemeris(
            "atm",
            "Milano Centrale",
            date="2026-12-18",
            start_time="08:00",
            end_time="08:30",
        )
        assert ep["stop"]["stop_id"] == "ST_CENTRALE"
        assert set(ep["stop"]["expanded_stop_ids"]) == {"ST_CENTRALE", "ST_CENTRALE_P1", "ST_CENTRALE_P2"}
        assert ep["count"] == 2
        assert [d["route_short_name"] for d in ep["departures"]] == ["M2", "M3"]
        assert [d["departure_time"] for d in ep["departures"]] == ["08:06:00", "08:11:00"]
        assert "date_out_of_range_warning" not in ep
        assert "ATM" in ep["attribution"]

        # 2) Route filter narrows to M3 only
        ep_m3 = await engine.stop_ephemeris(
            "atm",
            "ST_CENTRALE",
            date="2026-12-18",
            start_time="08:00",
            end_time="08:30",
            route_short_name="m3",
        )
        assert ep_m3["count"] == 1
        assert ep_m3["departures"][0]["route_short_name"] == "M3"

        # 3) Calendar exception: 2026-12-25 (Friday) removes S_WEEKDAY (type 2) and adds S_HOLIDAY (type 1)
        ep_hol = await engine.stop_ephemeris(
            "atm",
            "ST_CENTRALE",
            date="2026-12-25",
            start_time="08:00",
            end_time="10:00",
        )
        assert ep_hol["count"] == 1
        assert ep_hol["departures"][0]["trip_id"] == "T_M2_HOLIDAY"

        # 4) Substring stop resolution prefers location_type=1 and includes candidate_stops for other distinct matches
        ep_sub = await engine.stop_ephemeris(
            "atm",
            "Centrale",
            date="2026-12-18",
            start_time="08:00",
            end_time="08:30",
        )
        assert ep_sub["stop"]["stop_id"] == "ST_CENTRALE"
        assert "candidate_stops" in ep_sub
        cand_ids = {c["stop_id"] for c in ep_sub["candidate_stops"]}
        assert "ST_CENTRALE_BUS" in cand_ids
        # Child platforms of ST_CENTRALE should not clutter candidate_stops
        assert "ST_CENTRALE_P1" not in cand_ids

        # 5) Date out of range produces date_out_of_range_warning
        ep_oor = await engine.stop_ephemeris(
            "atm",
            "ST_CENTRALE",
            date="2027-06-01",
            start_time="08:00",
            end_time="09:00",
        )
        assert ep_oor["count"] == 0
        assert "date_out_of_range_warning" in ep_oor
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_ephemeris_overnight_and_cross_midnight_windows(tmp_path: Path) -> None:
    zip_data = _sample_atm_like_zip()
    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(200, content=zip_data))
    try:
        # 1) Normal early-morning window on Saturday 2026-12-19 00:00..01:00:
        #    MUST find BOTH:
        #    - T_N25_POSTMID at 24:20:00 from Friday 2026-12-18 (D - 1, S_WEEKDAY) -> wall-clock 00:20:00
        #    - T_N25_EARLY_SAT at 00:35:00 from Saturday 2026-12-19 (D, S_SAT) -> wall-clock 00:35:00
        ep_early = await engine.stop_ephemeris(
            "atm",
            "ST_CENTRALE",
            date="2026-12-19",
            start_time="00:00",
            end_time="01:00",
        )
        assert ep_early["count"] == 2
        assert [d["trip_id"] for d in ep_early["departures"]] == ["T_N25_POSTMID", "T_N25_EARLY_SAT"]
        assert ep_early["departures"][0]["departure_time"] == "00:20:00"
        assert ep_early["departures"][0]["gtfs_departure_time"] == "24:20:00"
        assert ep_early["departures"][0]["service_date"] == "2026-12-18"
        assert ep_early["departures"][1]["departure_time"] == "00:35:00"
        assert ep_early["departures"][1]["service_date"] == "2026-12-19"

        # 2) Cross-midnight window on Friday 2026-12-18 23:00..01:00:
        #    MUST find ALL THREE in chronological order without duplicates:
        #    - 23:45:00 (2026-12-18, T_N25_LATE)
        #    - 00:20:00 (2026-12-18 service day at 24:20:00, T_N25_POSTMID)
        #    - 00:35:00 (2026-12-19 service day at 00:35:00, T_N25_EARLY_SAT)
        ep_cross = await engine.stop_ephemeris(
            "atm",
            "ST_CENTRALE",
            date="2026-12-18",
            start_time="23:00",
            end_time="01:00",
        )
        assert ep_cross["window"]["cross_midnight"] is True
        assert ep_cross["count"] == 3
        assert [d["trip_id"] for d in ep_cross["departures"]] == [
            "T_N25_LATE",
            "T_N25_POSTMID",
            "T_N25_EARLY_SAT",
        ]
        assert [d["departure_time"] for d in ep_cross["departures"]] == [
            "23:45:00",
            "00:20:00",
            "00:35:00",
        ]
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_trenord_feed_without_calendar_txt_and_redirect(tmp_path: Path) -> None:
    zip_data = _sample_trenord_no_calendar_zip()
    final_url = "https://www.dati.lombardia.it/api/views/3z4k-mxz9/files/trenord.zip"

    def handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == GTFS_FEEDS["trenord"].url:
            return httpx.Response(302, headers={"Location": final_url})
        if str(request.url) == final_url:
            return httpx.Response(200, content=zip_data)
        return httpx.Response(404)

    engine, http = _make_engine(tmp_path, handler)
    try:
        meta = await engine.ensure_feed("trenord")
        assert meta["min_date"] == "20261213"
        assert meta["max_date"] == "20271211"

        ep = await engine.stop_ephemeris(
            "trenord",
            "Milano Centrale",
            date="2026-12-24",
            start_time="08:00",
            end_time="09:00",
        )
        assert ep["count"] == 1
        assert ep["departures"][0]["route_short_name"] == "RE2"
        assert ep["departures"][0]["departure_time"] == "08:05:00"

        # Status list reflects cached feed metadata accurately
        statuses = {s["feed_id"]: s for s in engine.list_feeds_status()}
        assert statuses["trenord"]["cached"] is True
        assert statuses["trenord"]["routes_count"] == 1
        assert statuses["trenord"]["stops_count"] == 2
        assert statuses["trenord"]["trips_count"] == 1
        assert statuses["trenord"]["min_date"] == "20261213"
        assert statuses["trenord"]["max_date"] == "20271211"
        assert statuses["atm"]["cached"] is False
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_concurrent_ensure_feed_downloads_only_once(tmp_path: Path) -> None:
    zip_data = _sample_atm_like_zip()
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, content=zip_data)

    engine, http = _make_engine(tmp_path, handler)
    try:
        results = await asyncio.gather(
            engine.ensure_feed("atm"),
            engine.ensure_feed("atm"),
            engine.ensure_feed("atm"),
        )
        assert calls == 1
        assert all(r["feed_id"] == "atm" and r["cached"] is True for r in results)
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_bad_zip_and_stale_fallback_propagation(tmp_path: Path) -> None:
    # 1) Initial download returning non-ZIP HTML raises UpstreamError with zero temp files left
    engine1, http1 = _make_engine(tmp_path / "bad", lambda req: httpx.Response(200, content=b"<html>error</html>"))
    try:
        with pytest.raises(UpstreamError) as exc_info:
            await engine1.ensure_feed("atm")
        assert "not a valid zip" in exc_info.value.message.lower()
        if http1.config.cache_dir.exists():
            assert [p.name for p in http1.config.cache_dir.iterdir() if not p.name.endswith(".lock")] == []
    finally:
        await http1.aclose()

    # 2) On TTL refresh, corrupt ZIP falls back to cached DB and propagates stale_cache_warning
    valid_zip = _sample_atm_like_zip()
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(200, content=valid_zip)
        return httpx.Response(200, content=b"not-a-zip")

    engine2, http2 = _make_engine(tmp_path / "fallback", handler, gtfs_ttl_hours=0.0)
    try:
        await engine2.ensure_feed("atm")
        search_res = await engine2.search("atm", kind="stops", query="Duomo")
        assert search_res["count"] == 1
        assert "stale_cache_warning" in search_res

        ep_res = await engine2.stop_ephemeris(
            "atm",
            "ST_CENTRALE",
            date="2026-12-18",
            start_time="08:00",
            end_time="08:30",
        )
        assert ep_res["count"] == 2
        assert "stale_cache_warning" in ep_res
    finally:
        await http2.aclose()


@pytest.mark.asyncio
async def test_subdirectory_zip_and_unsafe_paths_ignored(tmp_path: Path) -> None:
    zip_data = _make_zip_bytes(
        {
            "gtfs_subdir/stops.txt": "stop_id,stop_name,stop_lat,stop_lon\nS1,Stazione Nord,45.5,9.1\n",
            "gtfs_subdir/routes.txt": "route_id,route_short_name,route_long_name,route_type\nR1,10,Linea 10,3\n",
            "gtfs_subdir/trips.txt": "route_id,service_id,trip_id\nR1,SV1,T1\n",
            "gtfs_subdir/stop_times.txt": (
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence\nT1,09:00:00,09:00:00,S1,1\n"
            ),
            "gtfs_subdir/calendar_dates.txt": "service_id,date,exception_type\nSV1,20261224,1\n",
            "__MACOSX/._stops.txt": b"garbage",
            "../evil.txt": "should be ignored",
            "/abs/stops.txt": "should be ignored",
        }
    )
    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(200, content=zip_data))
    try:
        res = await engine.search("atm", kind="stops", query="Stazione Nord")
        assert res["count"] == 1
        assert res["results"][0]["stop_id"] == "S1"
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_default_late_night_window_wraps_across_midnight(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    zip_data = _sample_atm_like_zip()
    # Freeze Rome time to Friday 2026-12-18 23:15 -> default window 23:15..01:15 (cross_midnight=True)
    fixed_now = datetime(2026, 12, 18, 23, 15, 0, tzinfo=ROME_TZ)
    monkeypatch.setattr("tpl_lombardia_mcp.gtfs.rome_now", lambda: fixed_now)

    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(200, content=zip_data))
    try:
        ep = await engine.stop_ephemeris("atm", "ST_CENTRALE")
        assert ep["date"] == "2026-12-18"
        assert ep["window"] == {
            "start_time": "23:15",
            "end_time": "01:15",
            "cross_midnight": True,
        }
        assert [d["trip_id"] for d in ep["departures"]] == [
            "T_N25_LATE",
            "T_N25_POSTMID",
            "T_N25_EARLY_SAT",
        ]
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_validation_errors_and_corrupt_local_sqlite_recovery(tmp_path: Path) -> None:
    zip_data = _sample_atm_like_zip()
    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(200, content=zip_data))
    try:
        # Place a corrupt sqlite file on disk -> list_feeds_status reports cached=False without crashing
        http.config.cache_dir.mkdir(parents=True, exist_ok=True)
        (http.config.cache_dir / "atm.sqlite").write_bytes(b"corrupted sqlite bytes")
        statuses = {s["feed_id"]: s for s in engine.list_feeds_status()}
        assert statuses["atm"]["cached"] is False

        # ensure_feed auto-recovers by rebuilding cleanly
        meta = await engine.ensure_feed("atm")
        assert meta["cached"] is True
        assert meta["stops_count"] == 7

        with pytest.raises(ValueError, match="Invalid search kind"):
            await engine.search("atm", kind="trips")
        with pytest.raises(ValueError, match="Both lat and lon"):
            await engine.search("atm", kind="stops", lat=45.4)
        with pytest.raises(ValueError, match="radius_km must be > 0"):
            await engine.search("atm", kind="stops", lat=45.4, lon=9.2, radius_km=0)
        with pytest.raises(ValueError, match="Invalid date format"):
            await engine.stop_ephemeris("atm", "ST_CENTRALE", date="not-a-date")
        with pytest.raises(ValueError, match="Invalid time value"):
            await engine.stop_ephemeris("atm", "ST_CENTRALE", start_time="25:00")
        with pytest.raises(ValueError, match=r"stop must be a non-empty stop_id, stop_code, or stop_name\."):
            await engine.stop_ephemeris("atm", "   ")
        with pytest.raises(UpstreamError):
            await engine.stop_ephemeris("atm", "Stop That Does Not Exist")
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_corrupt_csv_and_deflate_errors_convert_to_upstream_error_and_stale_fallback(
    tmp_path: Path,
) -> None:
    # Oversized CSV field triggers csv.Error ("field larger than field limit") in Python 3.11+
    huge_field = "A" * 140_000
    bad_csv_zip = _make_zip_bytes(
        {
            "stops.txt": f"stop_id,stop_name,stop_lat,stop_lon\nS1,{huge_field},45.4,9.2\n",
            "routes.txt": "route_id,route_short_name,route_long_name,route_type\nR1,1,Line 1,3\n",
        }
    )

    # 1) Initial download with malformed CSV raises UpstreamError (not csv.Error) and leaves no temp files
    engine1, http1 = _make_engine(tmp_path / "init_csv", lambda req: httpx.Response(200, content=bad_csv_zip))
    try:
        with pytest.raises(UpstreamError) as exc_info:
            await engine1.ensure_feed("atm")
        assert exc_info.value.source == "gtfs:atm"
        if http1.config.cache_dir.exists():
            assert [p.name for p in http1.config.cache_dir.iterdir() if not p.name.endswith(".lock")] == []
    finally:
        await http1.aclose()

    # 2) On TTL refresh with malformed CSV, falls back to stale cache with stale_cache_warning
    valid_zip = _sample_atm_like_zip()
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(200, content=valid_zip)
        return httpx.Response(200, content=bad_csv_zip)

    engine2, http2 = _make_engine(tmp_path / "stale_csv", handler, gtfs_ttl_hours=0.0)
    try:
        await engine2.ensure_feed("atm")
        meta = await engine2.ensure_feed("atm", refresh=False)
        assert calls == 2
        assert "stale_cache_warning" in meta
    finally:
        await http2.aclose()

    # 3) Corrupt compressed payload inside a valid ZIP directory structure raises UpstreamError (zlib/BadZipFile)
    corrupt_deflate_bytes = bytearray(valid_zip)
    # Flip bytes inside the first compressed entry body (well past local file header)
    for idx in range(80, min(140, len(corrupt_deflate_bytes))):
        corrupt_deflate_bytes[idx] ^= 0xFF
    engine3, http3 = _make_engine(
        tmp_path / "corrupt_deflate",
        lambda req: httpx.Response(200, content=bytes(corrupt_deflate_bytes)),
    )
    try:
        with pytest.raises(UpstreamError) as exc_info3:
            await engine3.ensure_feed("atm")
        assert exc_info3.value.source == "gtfs:atm"
        if http3.config.cache_dir.exists():
            assert [p.name for p in http3.config.cache_dir.iterdir() if not p.name.endswith(".lock")] == []
    finally:
        await http3.aclose()


@pytest.mark.asyncio
async def test_corrupt_sqlite_during_query_and_sidecar_oserror_raises_upstream_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(200, content=_sample_atm_like_zip()))
    try:
        corrupt_db = tmp_path / "corrupt.sqlite"
        corrupt_db.write_bytes(b"not a valid sqlite database file")

        blocking_file = tmp_path / "not_a_dir"
        blocking_file.write_text("file", encoding="utf-8")
        with pytest.raises(UpstreamError) as sidecar_exc:
            engine._write_meta_sidecar(blocking_file / "corrupt.sqlite", {"checked_at": "2026-12-18T00:00:00Z"})
        assert sidecar_exc.value.source == "gtfs"

        with pytest.raises(UpstreamError) as search_exc:
            engine._search_sync(corrupt_db, "stops", "Duomo", None, None, 1.0, 10)
        assert search_exc.value.source == "gtfs"

        win_start = datetime(2026, 12, 18, 7, 0, tzinfo=UTC)
        win_end = datetime(2026, 12, 18, 8, 0, tzinfo=UTC)
        with pytest.raises(UpstreamError) as eph_exc:
            engine._ephemeris_sync(
                corrupt_db,
                "ST_CENTRALE",
                date(2026, 12, 18),
                win_start,
                win_end,
                None,
                10,
            )
        assert eph_exc.value.source == "gtfs"

        # OSError in _search_sync and _ephemeris_sync (e.g. unreadable path resolution) also wraps to UpstreamError
        def _boom_resolve(self: Path, strict: bool = False) -> Path:
            raise PermissionError("unreadable path")

        monkeypatch.setattr(Path, "resolve", _boom_resolve)
        with pytest.raises(UpstreamError) as search_os_exc:
            engine._search_sync(corrupt_db, "stops", "Duomo", None, None, 1.0, 10)
        assert search_os_exc.value.source == "gtfs"

        with pytest.raises(UpstreamError) as eph_os_exc:
            engine._ephemeris_sync(
                corrupt_db,
                "ST_CENTRALE",
                date(2026, 12, 18),
                win_start,
                win_end,
                None,
                10,
            )
        assert eph_os_exc.value.source == "gtfs"
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_outdated_schema_version_rebuilds_without_conditional_headers_and_rejects_304(
    tmp_path: Path,
) -> None:
    zip_data = _sample_atm_like_zip()
    requests_seen: list[httpx.Request] = []
    return_304 = False

    def handler(request: httpx.Request) -> httpx.Response:
        requests_seen.append(request)
        if return_304:
            return httpx.Response(304)
        return httpx.Response(
            200,
            content=zip_data,
            headers={"ETag": '"atm-etag-v1"', "Last-Modified": "Tue, 01 Dec 2026 22:00:20 GMT"},
        )

    engine, http = _make_engine(tmp_path, handler, gtfs_ttl_hours=24.0)
    try:
        await engine.ensure_feed("atm")
        db_path = http.config.cache_dir / "atm.sqlite"
        inode_before = db_path.stat().st_ino

        # Downgrade schema_version in local meta while keeping fresh checked_at + ETag/Last-Modified
        conn = sqlite3.connect(str(db_path))
        conn.execute("UPDATE meta SET value = '0' WHERE key = 'schema_version'")
        conn.commit()
        conn.close()

        # 1) Outdated schema_version must NOT send conditional headers and must perform full rebuild
        meta_rebuilt = await engine.ensure_feed("atm")
        assert len(requests_seen) == 2
        second_headers = {k.lower(): v for k, v in requests_seen[1].headers.items()}
        assert "if-none-match" not in second_headers
        assert "if-modified-since" not in second_headers
        assert db_path.stat().st_ino != inode_before
        assert meta_rebuilt["cached"] is True

        conn = sqlite3.connect(str(db_path))
        schema_after = conn.execute("SELECT value FROM meta WHERE key = 'schema_version'").fetchone()[0]
        conn.close()
        assert schema_after == "2"

        # 2) If schema_version is outdated and upstream spuriously returns 304, never reuse old DB
        conn = sqlite3.connect(str(db_path))
        conn.execute("UPDATE meta SET value = '0' WHERE key = 'schema_version'")
        conn.commit()
        conn.close()
        return_304 = True
        with pytest.raises(UpstreamError) as exc_info:
            await engine.ensure_feed("atm")
        assert exc_info.value.status_code == 304
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_stop_ephemeris_normalizes_whitespace_route_short_name(tmp_path: Path) -> None:
    zip_data = _sample_atm_like_zip()
    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(200, content=zip_data))
    try:
        ep_blank = await engine.stop_ephemeris(
            "atm",
            "ST_CENTRALE",
            date="2026-12-18",
            start_time="08:00",
            end_time="08:30",
            route_short_name="   ",
        )
        assert ep_blank["route_filter"] is None
        assert ep_blank["count"] == 2
        assert [d["route_short_name"] for d in ep_blank["departures"]] == ["M2", "M3"]

        ep_padded = await engine.stop_ephemeris(
            "atm",
            "ST_CENTRALE",
            date="2026-12-18",
            start_time="08:00",
            end_time="08:30",
            route_short_name="  M3  ",
        )
        assert ep_padded["route_filter"] == "M3"
        assert ep_padded["count"] == 1
        assert ep_padded["departures"][0]["route_short_name"] == "M3"
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_sql_like_wildcard_escaping_in_search_and_ephemeris(tmp_path: Path) -> None:
    zip_data = _make_zip_bytes(
        {
            "stops.txt": (
                "stop_id,stop_code,stop_name,stop_lat,stop_lon,location_type\n"
                "S_PLAIN,1,Milano Nord,45.50,9.20,0\n"
                "S_PCT,2,Fermata 100% Verde,45.51,9.21,0\n"
                "S_UND,3,Stop_Alpha,45.52,9.22,0\n"
                "S_BSL,4,Via\\Piazza,45.53,9.23,0\n"
            ),
            "routes.txt": (
                "route_id,route_short_name,route_long_name,route_type\n"
                "R1,100%,Linea 100% Elettrica,3\n"
                "R2,A_1,Linea A_1,3\n"
                "R3,PLAIN,Linea Normale,3\n"
            ),
            "calendar.txt": (
                "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                "ALL,1,1,1,1,1,1,1,20261201,20261231\n"
            ),
            "trips.txt": ("route_id,service_id,trip_id,trip_headsign\nR1,ALL,T1,Capolinea\n"),
            "stop_times.txt": (
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence\nT1,08:10:00,08:10:00,S_PCT,1\n"
            ),
        }
    )
    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(200, content=zip_data))
    try:
        # '%' must NOT match every stop/route
        res_pct = await engine.search("atm", kind="stops", query="%")
        assert [r["stop_id"] for r in res_pct["results"]] == ["S_PCT"]

        res_und = await engine.search("atm", kind="stops", query="_")
        assert [r["stop_id"] for r in res_und["results"]] == ["S_UND"]

        res_bsl = await engine.search("atm", kind="stops", query="\\")
        assert [r["stop_id"] for r in res_bsl["results"]] == ["S_BSL"]

        res_route_pct = await engine.search("atm", kind="routes", query="%")
        assert [r["route_id"] for r in res_route_pct["results"]] == ["R1"]

        # Ephemeris substring lookup with '%' resolves only S_PCT, not S_PLAIN
        ep = await engine.stop_ephemeris("atm", "100%", date="2026-12-18", start_time="08:00", end_time="09:00")
        assert ep["stop"]["stop_id"] == "S_PCT"
        assert ep["count"] == 1
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_numeric_coord_and_radius_validation_raises_value_error(tmp_path: Path) -> None:
    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(500))
    try:
        for bad_lat, bad_lon in [
            (float("nan"), 9.2),
            (45.4, float("inf")),
            (-91.0, 9.2),
            (45.4, 181.0),
            (45.4, None),
            (None, 9.2),
        ]:
            with pytest.raises(ValueError, match=r"lat|lon"):
                await engine.search("atm", kind="stops", lat=bad_lat, lon=bad_lon)

        for bad_radius in [0.0, -2.5, float("nan"), float("inf"), 600.0]:
            with pytest.raises(ValueError, match="radius_km"):
                await engine.search("atm", kind="stops", lat=45.4, lon=9.2, radius_km=bad_radius)
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_stop_code_resolution_and_combining_mark_queries(tmp_path: Path) -> None:
    zip_data = _make_zip_bytes(
        {
            "stops.txt": (
                "stop_id,stop_code,stop_name,stop_lat,stop_lon,location_type\n"
                "ST_1,ATM1234,Piazza Duomo,45.4642,9.1900,0\n"
                "ST_2,99999,Via Torino,45.4620,9.1850,0\n"
            ),
            "routes.txt": "route_id,route_short_name,route_long_name,route_type\nR1,15,Duomo - Rozzano,0\n",
            "calendar.txt": (
                "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                "ALL,1,1,1,1,1,1,1,20261201,20261231\n"
            ),
            "trips.txt": "route_id,service_id,trip_id,trip_headsign\nR1,ALL,T1,Rozzano\n",
            "stop_times.txt": (
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                "T1,08:15:00,08:15:00,ST_1,1\n"
                "T1,08:20:00,08:20:00,ST_2,2\n"
            ),
        }
    )
    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(200, content=zip_data))
    try:
        # Case-insensitive public stop_code resolution
        ep_code = await engine.stop_ephemeris("atm", "atm1234", date="2026-12-18", start_time="08:00", end_time="09:00")
        assert ep_code["stop"]["stop_id"] == "ST_1"
        assert ep_code["stop"]["stop_code"] == "ATM1234"
        assert ep_code["count"] == 1

        # Combining-mark-only queries must NOT match everything
        res_stops = await engine.search("atm", kind="stops", query="\u0301\u0308")
        assert res_stops["count"] == 0
        assert res_stops["results"] == []

        res_routes = await engine.search("atm", kind="routes", query="\u0301")
        assert res_routes["count"] == 0
        assert res_routes["results"] == []

        with pytest.raises(UpstreamError, match="not found"):
            await engine.stop_ephemeris("atm", "\u0301", date="2026-12-18", start_time="08:00", end_time="09:00")

        # Combining-mark-only route_short_name yields 0 departures rather than matching empty route names
        ep_route_mark = await engine.stop_ephemeris(
            "atm",
            "ST_1",
            date="2026-12-18",
            start_time="08:00",
            end_time="09:00",
            route_short_name="\u0301",
        )
        assert ep_route_mark["count"] == 0
    finally:
        await http.aclose()


def test_gtfs_dst_noon_minus_12h_transitions() -> None:
    # Spring-forward in Europe/Rome: 2026-03-29 (02:00 CET -> 03:00 CEST)
    # Anchor = noon CEST (10:00 UTC) - 12h = 2026-03-28 22:00 UTC
    spring = date(2026, 3, 29)
    dt_0130 = _wall_clock_dt(spring, 1 * 3600 + 30 * 60)
    dt_0230 = _wall_clock_dt(spring, 2 * 3600 + 30 * 60)
    dt_0300 = _wall_clock_dt(spring, 3 * 3600)
    dt_0800 = _wall_clock_dt(spring, 8 * 3600)
    assert dt_0130.isoformat() == "2026-03-29T00:30:00+01:00"
    assert dt_0230.isoformat() == "2026-03-29T01:30:00+01:00"  # Valid CET, never nonexistent 02:30
    assert dt_0300.isoformat() == "2026-03-29T03:00:00+02:00"
    assert dt_0800.isoformat() == "2026-03-29T08:00:00+02:00"

    # Fall-back in Europe/Rome: 2026-10-25 (03:00 CEST -> 02:00 CET)
    # Anchor = noon CET (11:00 UTC) - 12h = 2026-10-24 23:00 UTC
    fall = date(2026, 10, 25)
    fb_0130 = _wall_clock_dt(fall, 1 * 3600 + 30 * 60)
    fb_0230 = _wall_clock_dt(fall, 2 * 3600 + 30 * 60)
    fb_0800 = _wall_clock_dt(fall, 8 * 3600)
    assert fb_0130.isoformat() == "2026-10-25T02:30:00+02:00"  # First 02:30 (CEST, fold=0)
    assert fb_0230.isoformat() == "2026-10-25T02:30:00+01:00"  # Second 02:30 (CET, fold=1)
    assert fb_0130.fold == 0
    assert fb_0230.fold == 1
    assert fb_0130.astimezone(UTC) < fb_0230.astimezone(UTC)
    assert fb_0800.isoformat() == "2026-10-25T08:00:00+01:00"


@pytest.mark.asyncio
async def test_location_type_ranking_and_parent_expansion_excludes_entrances(tmp_path: Path) -> None:
    zip_data = _make_zip_bytes(
        {
            "stops.txt": (
                "stop_id,stop_code,stop_name,stop_lat,stop_lon,location_type,parent_station\n"
                "ST_ENT_ONLY,,Loreto,45.4860,9.2170,2,\n"
                "ST_STOP_0,,Loreto,45.4861,9.2171,0,\n"
                "ST_HUB,,Garibaldi FS,45.4840,9.1870,1,\n"
                "ST_HUB_PLAT,,Garibaldi FS M2,45.4841,9.1871,0,ST_HUB\n"
                "ST_HUB_ENT,,Garibaldi FS Uscita A,45.4842,9.1872,2,ST_HUB\n"
                "ST_HUB_NODE,,Garibaldi FS Mezzanino,45.4843,9.1873,3,ST_HUB\n"
            ),
            "routes.txt": "route_id,route_short_name,route_long_name,route_type\nR1,M2,Metro 2,1\n",
            "calendar.txt": (
                "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                "ALL,1,1,1,1,1,1,1,20261201,20261231\n"
            ),
            "trips.txt": ("route_id,service_id,trip_id,trip_headsign\nR1,ALL,T1,Gessate\nR1,ALL,T2,Assago\n"),
            "stop_times.txt": (
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                "T1,08:10:00,08:10:00,ST_STOP_0,1\n"
                "T1,08:20:00,08:20:00,ST_HUB_PLAT,2\n"
                "T2,08:15:00,08:15:00,ST_HUB_PLAT,1\n"
                "T2,08:25:00,08:25:00,ST_STOP_0,2\n"
            ),
        }
    )
    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(200, content=zip_data))
    try:
        # Exact name "Loreto": location_type=0 stop MUST beat location_type=2 entrance
        # (even though ST_ENT_ONLY sorts before ST_STOP_0 alphabetically)
        ep_loreto = await engine.stop_ephemeris(
            "atm", "Loreto", date="2026-12-18", start_time="08:00", end_time="09:00"
        )
        assert ep_loreto["stop"]["stop_id"] == "ST_STOP_0"
        assert ep_loreto["count"] == 1
        assert ep_loreto["departures"][0]["trip_id"] == "T1"

        # Search also ranks location_type=0 ahead of location_type=2
        s_loreto = await engine.search("atm", kind="stops", query="Loreto")
        assert [r["stop_id"] for r in s_loreto["results"]] == ["ST_STOP_0", "ST_ENT_ONLY"]

        # Parent station expansion includes ST_HUB_PLAT (type 0) but excludes ST_HUB_ENT (2) and ST_HUB_NODE (3)
        ep_hub = await engine.stop_ephemeris(
            "atm", "Garibaldi FS", date="2026-12-18", start_time="08:00", end_time="09:00"
        )
        assert ep_hub["stop"]["stop_id"] == "ST_HUB"
        assert ep_hub["stop"]["expanded_stop_ids"] == ["ST_HUB", "ST_HUB_PLAT"]
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_terminus_and_dropoff_only_exclusion_and_atm_route_id_filter(tmp_path: Path) -> None:
    zip_data = _make_zip_bytes(
        {
            "stops.txt": (
                "stop_id,stop_code,stop_name,stop_lat,stop_lon,location_type\n"
                "ST_A,10,Milano Centrale,45.4859,9.2043,0\n"
                "ST_B,20,Lambrate,45.4850,9.2370,0\n"
                "ST_C,30,Bergamo,45.6908,9.6754,0\n"
            ),
            # ATM style: route_id="M1" with route_short_name="1"
            "routes.txt": (
                "route_id,route_short_name,route_long_name,route_type\n"
                "M1,1,Sesto FS - Rho Fieramilano,1\n"
                "R_TRAM1,1,Greco - Roserio,0\n"
            ),
            "calendar.txt": (
                "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                "ALL,1,1,1,1,1,1,1,20261201,20261231\n"
            ),
            "trips.txt": (
                "route_id,service_id,trip_id,trip_headsign\nM1,ALL,T_M1,Bergamo\nR_TRAM1,ALL,T_TRAM,Roserio\n"
            ),
            "stop_times.txt": (
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence,pickup_type,drop_off_type\n"
                "T_M1,08:05:00,08:05:00,ST_A,1,0,0\n"
                "T_M1,08:12:00,08:12:00,ST_B,2,1,0\n"
                "T_M1,08:45:00,08:45:00,ST_C,3,0,0\n"
                "T_TRAM,08:10:00,08:10:00,ST_A,1,0,0\n"
                "T_TRAM,08:30:00,08:30:00,ST_C,2,0,0\n"
            ),
        }
    )
    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(200, content=zip_data))
    try:
        # 1) Terminus stop ST_C (max_stop_seq for both multi-stop trips) excluded by default
        ep_term = await engine.stop_ephemeris("atm", "ST_C", date="2026-12-18", start_time="08:00", end_time="09:00")
        assert ep_term["count"] == 0

        # include_arrivals=True returns both terminus arrivals and exposes pickup_type
        ep_term_all = await engine.stop_ephemeris(
            "atm", "ST_C", date="2026-12-18", start_time="08:00", end_time="09:00", include_arrivals=True
        )
        assert ep_term_all["count"] == 2
        assert all("pickup_type" in d for d in ep_term_all["departures"])

        # 2) Mid-trip drop-off-only stop ST_B (pickup_type=1) excluded by default, included with include_arrivals=True
        ep_dropoff = await engine.stop_ephemeris("atm", "ST_B", date="2026-12-18", start_time="08:00", end_time="09:00")
        assert ep_dropoff["count"] == 0

        ep_dropoff_all = await engine.stop_ephemeris(
            "atm", "ST_B", date="2026-12-18", start_time="08:00", end_time="09:00", include_arrivals=True
        )
        assert ep_dropoff_all["count"] == 1
        assert ep_dropoff_all["departures"][0]["pickup_type"] == 1

        # 3) ATM Metro M1 filter matches route_id="M1" even when route_short_name="1"
        ep_m1 = await engine.stop_ephemeris(
            "atm",
            "ST_A",
            date="2026-12-18",
            start_time="08:00",
            end_time="09:00",
            route_short_name="m1",
        )
        assert ep_m1["count"] == 1
        assert ep_m1["departures"][0]["route_id"] == "M1"
        assert ep_m1["departures"][0]["route_short_name"] == "1"
        assert ep_m1["departures"][0]["pickup_type"] == 0

        # Search routes by "M1" also finds ATM route_id="M1"
        s_m1 = await engine.search("atm", kind="routes", query="M1")
        assert [r["route_id"] for r in s_m1["results"]] == ["M1"]
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_date_formats_and_blank_date_time_defaults(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    zip_data = _sample_atm_like_zip()
    fixed_now = datetime(2026, 12, 18, 8, 0, 0, tzinfo=ROME_TZ)
    monkeypatch.setattr("tpl_lombardia_mcp.gtfs.rome_now", lambda: fixed_now)

    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(200, content=zip_data))
    try:
        # DD/MM/YYYY + blank start_time/end_time defaults to Rome now .. +2h
        ep_it = await engine.stop_ephemeris("atm", "ST_CENTRALE", date="18/12/2026", start_time="   ", end_time="")
        assert ep_it["date"] == "2026-12-18"
        assert ep_it["window"] == {"start_time": "08:00", "end_time": "10:00", "cross_midnight": False}
        assert ep_it["count"] == 2

        # Compact YYYYMMDD + blank date defaults to Rome today
        ep_compact = await engine.stop_ephemeris(
            "atm", "ST_CENTRALE", date="20261218", start_time="08:00", end_time="08:30"
        )
        assert ep_compact["date"] == "2026-12-18"
        assert ep_compact["count"] == 2

        ep_blank_date = await engine.stop_ephemeris(
            "atm", "ST_CENTRALE", date="  ", start_time="08:00", end_time="08:30"
        )
        assert ep_blank_date["date"] == "2026-12-18"
        assert ep_blank_date["count"] == 2
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_freshness_huge_ttl_oserror_in_read_meta_and_resource_safety(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1) Huge gtfs_ttl_hours does not raise OverflowError in _is_fresh
    engine, http = _make_engine(
        tmp_path, lambda req: httpx.Response(200, content=_sample_atm_like_zip()), gtfs_ttl_hours=1e12
    )
    try:
        meta = await engine.ensure_feed("atm")
        assert meta["cached"] is True
        raw_meta = engine._read_meta(http.config.cache_dir / "atm.sqlite")
        assert raw_meta is not None
        assert engine._is_fresh(raw_meta) is True

        # Non-finite NaN TTL is treated as not fresh
        engine_nan, http_nan = _make_engine(
            tmp_path / "nan_ttl", lambda req: httpx.Response(500), gtfs_ttl_hours=float("nan")
        )
        try:
            assert engine_nan._is_fresh(raw_meta) is False
        finally:
            await http_nan.aclose()

        # 2) OSError in _read_meta is guarded so list_feeds_status never leaks PermissionError/OSError
        def _boom_exists(self: Path) -> bool:
            raise PermissionError("unreadable cache dir")

        monkeypatch.setattr(Path, "exists", _boom_exists)
        statuses = engine.list_feeds_status()
        assert all(s["cached"] is False for s in statuses)
    finally:
        await http.aclose()

    # 3) _open_sqlite closes connection if PRAGMA execution fails
    closed_flag = False

    class _FakeConn:
        def execute(self, sql: str) -> Any:
            raise sqlite3.DatabaseError("corrupt pragma")

        def close(self) -> None:
            nonlocal closed_flag
            closed_flag = True

    monkeypatch.setattr(sqlite3, "connect", lambda *a, **kw: _FakeConn())
    with pytest.raises(sqlite3.DatabaseError):
        _open_sqlite(tmp_path / "x.sqlite", readonly=True)
    assert closed_flag is True


def test_open_csv_member_closes_stream_on_header_failure_and_misc_helpers() -> None:
    # _format_ymd_iso rejects non-ASCII digits
    assert _format_ymd_iso("20261224") == "2026-12-24"
    assert _format_ymd_iso("٢٠٢٦١٢٢٤") == "٢٠٢٦١٢٢٤"

    # _open_csv_member closes raw stream even when header exceeds max_bytes on line 1
    big_header = "col_" + ("x" * 200) + "\n1\n"
    zip_bytes = _make_zip_bytes({"stops.txt": big_header})
    with zipfile.ZipFile(io.BytesIO(zip_bytes), "r") as zf:
        info = zf.getinfo("stops.txt")
        opened_streams: list[Any] = []
        real_open = zf.open

        def _tracking_open(name: Any, mode: str = "r") -> Any:
            s = real_open(name, mode)
            opened_streams.append(s)
            return s

        zf.open = _tracking_open  # type: ignore[method-assign]
        with (
            pytest.raises(UpstreamError, match="exceeded maximum allowed size"),
            _open_csv_member(zf, info, max_bytes=32, total_counter=[0], source="gtfs:test"),
        ):
            pass
        assert len(opened_streams) == 1
        assert opened_streams[0].closed is True


@pytest.mark.asyncio
async def test_duplicate_primary_keys_report_exact_sqlite_counts(tmp_path: Path) -> None:
    zip_data = _make_zip_bytes(
        {
            "stops.txt": ("stop_id,stop_name,stop_lat,stop_lon\nS1,Stop One,45.4,9.2\nS1,Stop One Updated,45.4,9.2\n"),
            "routes.txt": (
                "route_id,route_short_name,route_long_name,route_type\nR1,1,Line 1,3\nR1,1,Line 1 Updated,3\n"
            ),
            "trips.txt": ("route_id,service_id,trip_id\nR1,SV1,T1\nR1,SV1,T1\n"),
            "stop_times.txt": "trip_id,arrival_time,departure_time,stop_id,stop_sequence\nT1,08:00:00,08:00:00,S1,1\n",
        }
    )
    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(200, content=zip_data))
    try:
        meta = await engine.ensure_feed("atm")
        assert meta["stops_count"] == 1
        assert meta["routes_count"] == 1
        assert meta["trips_count"] == 1
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_stop_ephemeris_dst_spring_forward_and_fall_back_window_slicing(tmp_path: Path) -> None:
    zip_data = _make_zip_bytes(
        {
            "stops.txt": (
                "stop_id,stop_code,stop_name,stop_lat,stop_lon,location_type\n"
                "ST_1,100,Milano Centrale,45.4859,9.2043,0\n"
                "ST_2,200,Duomo,45.4642,9.1900,0\n"
            ),
            "routes.txt": "route_id,route_short_name,route_long_name,route_type\nR_N1,N1,Notturna 1,3\n",
            "calendar_dates.txt": ("service_id,date,exception_type\nSVC_SPRING,20260329,1\nSVC_FALL,20261025,1\n"),
            "trips.txt": (
                "route_id,service_id,trip_id,trip_headsign\n"
                "R_N1,SVC_SPRING,T_SP_0030,Duomo\n"
                "R_N1,SVC_SPRING,T_SP_0130,Duomo\n"
                "R_N1,SVC_SPRING,T_SP_0230,Duomo\n"
                "R_N1,SVC_FALL,T_FB_0030,Duomo\n"
                "R_N1,SVC_FALL,T_FB_0130,Duomo\n"
                "R_N1,SVC_FALL,T_FB_0230,Duomo\n"
                "R_N1,SVC_FALL,T_FB_0330,Duomo\n"
            ),
            "stop_times.txt": (
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                # Spring-forward 2026-03-29 (anchor = 2026-03-28 22:00Z = 2026-03-28 23:00+01:00):
                # gtfs 00:30:00 -> 2026-03-28 23:30+01:00 (previous wall-clock day!)
                "T_SP_0030,00:30:00,00:30:00,ST_1,1\n"
                "T_SP_0030,00:45:00,00:45:00,ST_2,2\n"
                # gtfs 01:30:00 -> 2026-03-29 00:30+01:00
                "T_SP_0130,01:30:00,01:30:00,ST_1,1\n"
                "T_SP_0130,01:45:00,01:45:00,ST_2,2\n"
                # gtfs 02:30:00 -> 2026-03-29 01:30+01:00
                "T_SP_0230,02:30:00,02:30:00,ST_1,1\n"
                "T_SP_0230,02:45:00,02:45:00,ST_2,2\n"
                # Fall-back 2026-10-25 (anchor = 2026-10-24 23:00Z = 2026-10-25 01:00+02:00):
                # gtfs 00:30:00 -> 2026-10-25 01:30+02:00
                "T_FB_0030,00:30:00,00:30:00,ST_1,1\n"
                "T_FB_0030,00:45:00,00:45:00,ST_2,2\n"
                # gtfs 01:30:00 -> 2026-10-25 02:30+02:00 (first 02:30, fold=0)
                "T_FB_0130,01:30:00,01:30:00,ST_1,1\n"
                "T_FB_0130,01:45:00,01:45:00,ST_2,2\n"
                # gtfs 02:30:00 -> 2026-10-25 02:30+01:00 (second 02:30, fold=1)
                "T_FB_0230,02:30:00,02:30:00,ST_1,1\n"
                "T_FB_0230,02:45:00,02:45:00,ST_2,2\n"
                # gtfs 03:30:00 -> 2026-10-25 03:30+01:00
                "T_FB_0330,03:30:00,03:30:00,ST_1,1\n"
                "T_FB_0330,03:45:00,03:45:00,ST_2,2\n"
            ),
        }
    )
    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(200, content=zip_data))
    try:
        # 1) Spring-forward 2026-03-29 00:00..01:00:
        #    MUST find gtfs 01:30:00 (= 00:30+01:00 local) and NOT gtfs 00:30:00 (= 2026-03-28 23:30+01:00)
        ep_sp = await engine.stop_ephemeris("atm", "ST_1", date="2026-03-29", start_time="00:00", end_time="01:00")
        assert [d["trip_id"] for d in ep_sp["departures"]] == ["T_SP_0130"]
        assert ep_sp["departures"][0]["departure_datetime"] == "2026-03-29T00:30:00+01:00"
        assert ep_sp["departures"][0]["gtfs_departure_time"] == "01:30:00"

        # And querying 2026-03-28 23:00..24:00 MUST find T_SP_0030 from d_next (2026-03-29 service day)
        ep_sp_prev = await engine.stop_ephemeris("atm", "ST_1", date="2026-03-28", start_time="23:00", end_time="24:00")
        assert [d["trip_id"] for d in ep_sp_prev["departures"]] == ["T_SP_0030"]
        assert ep_sp_prev["departures"][0]["departure_datetime"] == "2026-03-28T23:30:00+01:00"
        assert ep_sp_prev["departures"][0]["service_date"] == "2026-03-29"

        # 2) Fall-back 2026-10-25 02:00..03:00:
        #    MUST find BOTH 02:30+02:00 (gtfs 01:30:00) and 02:30+01:00 (gtfs 02:30:00) in chronological order!
        ep_fb = await engine.stop_ephemeris("atm", "ST_1", date="2026-10-25", start_time="02:00", end_time="03:00")
        assert [d["trip_id"] for d in ep_fb["departures"]] == ["T_FB_0130", "T_FB_0230"]
        assert [d["departure_datetime"] for d in ep_fb["departures"]] == [
            "2026-10-25T02:30:00+02:00",
            "2026-10-25T02:30:00+01:00",
        ]
        assert [d["gtfs_departure_time"] for d in ep_fb["departures"]] == ["01:30:00", "02:30:00"]
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_ensure_feed_wraps_oserror_and_falls_back_to_stale_cache(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    zip_data = _sample_atm_like_zip()

    # 1) OSError during initial ensure_feed (stream_to_file) converts to UpstreamError
    engine1, http1 = _make_engine(tmp_path / "init_oserr", lambda req: httpx.Response(200, content=zip_data))
    try:

        async def _boom_stream(*args: Any, **kwargs: Any) -> dict[str, Any]:
            raise OSError("disk full")

        monkeypatch.setattr(http1, "stream_to_file", _boom_stream)
        with pytest.raises(UpstreamError, match="Failed writing GTFS cache") as exc_info:
            await engine1.ensure_feed("atm")
        assert exc_info.value.source == "gtfs:atm"
    finally:
        await http1.aclose()

    # 2) OSError during TTL refresh falls back to stale cache (refresh=False) and raises UpstreamError (refresh=True)
    engine2, http2 = _make_engine(
        tmp_path / "refresh_oserr",
        lambda req: httpx.Response(200, content=zip_data),
        gtfs_ttl_hours=0.0,
    )
    try:
        await engine2.ensure_feed("atm")

        async def _boom_refresh(*args: Any, **kwargs: Any) -> dict[str, Any]:
            raise PermissionError("read-only cache dir")

        monkeypatch.setattr(http2, "stream_to_file", _boom_refresh)

        stale = await engine2.ensure_feed("atm", refresh=False)
        assert stale["cached"] is True
        assert "stale_cache_warning" in stale
        assert "Failed writing GTFS cache" in stale["stale_cache_warning"]

        with pytest.raises(UpstreamError, match="Failed writing GTFS cache"):
            await engine2.ensure_feed("atm", refresh=True)
    finally:
        await http2.aclose()

    # 3) OSError from mkdir inside _build_sqlite_from_zip is wrapped into UpstreamError
    engine3, http3 = _make_engine(tmp_path / "mkdir_oserr", lambda req: httpx.Response(200, content=zip_data))
    try:
        dummy_zip = tmp_path / "dummy.zip"
        dummy_zip.write_bytes(zip_data)
        blocking_file = tmp_path / "not_a_dir"
        blocking_file.write_text("file", encoding="utf-8")
        with pytest.raises(UpstreamError, match="Failed to index GTFS archive") as exc_info3:
            engine3._build_sqlite_from_zip("atm", dummy_zip, blocking_file / "atm.sqlite", {})
        assert exc_info3.value.source == "gtfs:atm"
    finally:
        await http3.aclose()


@pytest.mark.asyncio
async def test_dst_spring_forward_gap_windows_on_2026_03_29(tmp_path: Path) -> None:
    # Spring-forward in Europe/Rome: 2026-03-29 (02:00 CET -> 03:00 CEST).
    # Anchor = 2026-03-29 12:00+02:00 (10:00 UTC) - 12h = 2026-03-28 22:00 UTC = 2026-03-28 23:00+01:00.
    # GTFS sec -> Rome wall clock:
    #   01:30:00 -> 2026-03-29 00:30+01:00
    #   02:30:00 -> 2026-03-29 01:30+01:00
    #   02:50:00 -> 2026-03-29 01:50+01:00
    #   03:00:00 -> 2026-03-29 03:00+02:00
    #   03:15:00 -> 2026-03-29 03:15+02:00
    #   03:45:00 -> 2026-03-29 03:45+02:00
    zip_data = _make_zip_bytes(
        {
            "stops.txt": (
                "stop_id,stop_name,stop_lat,stop_lon,location_type\n"
                "ST_1,Milano Centrale,45.4859,9.2043,0\n"
                "ST_2,Duomo,45.4642,9.1900,0\n"
            ),
            "routes.txt": "route_id,route_short_name,route_long_name,route_type\nR_N1,N1,Notturna 1,3\n",
            "calendar_dates.txt": "service_id,date,exception_type\nSVC_SP,20260329,1\n",
            "trips.txt": (
                "route_id,service_id,trip_id,trip_headsign\n"
                "R_N1,SVC_SP,T_0030,Duomo\n"
                "R_N1,SVC_SP,T_0130,Duomo\n"
                "R_N1,SVC_SP,T_0150,Duomo\n"
                "R_N1,SVC_SP,T_0300,Duomo\n"
                "R_N1,SVC_SP,T_0315,Duomo\n"
                "R_N1,SVC_SP,T_0345,Duomo\n"
            ),
            "stop_times.txt": (
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                "T_0030,01:30:00,01:30:00,ST_1,1\n"
                "T_0030,01:40:00,01:40:00,ST_2,2\n"
                "T_0130,02:30:00,02:30:00,ST_1,1\n"
                "T_0130,02:40:00,02:40:00,ST_2,2\n"
                "T_0150,02:50:00,02:50:00,ST_1,1\n"
                "T_0150,02:55:00,02:55:00,ST_2,2\n"
                "T_0300,03:00:00,03:00:00,ST_1,1\n"
                "T_0300,03:10:00,03:10:00,ST_2,2\n"
                "T_0315,03:15:00,03:15:00,ST_1,1\n"
                "T_0315,03:25:00,03:25:00,ST_2,2\n"
                "T_0345,03:45:00,03:45:00,ST_1,1\n"
                "T_0345,03:55:00,03:55:00,ST_2,2\n"
            ),
        }
    )
    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(200, content=zip_data))
    try:
        # 1) 01:45..02:30 (end falls in spring-forward gap -> clamped to 01:59:59+01:00)
        ep1 = await engine.stop_ephemeris("atm", "ST_1", date="2026-03-29", start_time="01:45", end_time="02:30")
        assert [d["trip_id"] for d in ep1["departures"]] == ["T_0150"]
        assert ep1["departures"][0]["departure_datetime"] == "2026-03-29T01:50:00+01:00"

        # 2) 00:30..02:30 (captures everything up to 01:59:59+01:00, excludes 03:00+02:00)
        ep2 = await engine.stop_ephemeris("atm", "ST_1", date="2026-03-29", start_time="00:30", end_time="02:30")
        assert [d["trip_id"] for d in ep2["departures"]] == ["T_0030", "T_0130", "T_0150"]

        # 3) 02:30..03:30 (start falls in spring-forward gap -> clamped to 03:00:00+02:00)
        ep3 = await engine.stop_ephemeris("atm", "ST_1", date="2026-03-29", start_time="02:30", end_time="03:30")
        assert [d["trip_id"] for d in ep3["departures"]] == ["T_0300", "T_0315"]
        assert [d["departure_datetime"] for d in ep3["departures"]] == [
            "2026-03-29T03:00:00+02:00",
            "2026-03-29T03:15:00+02:00",
        ]

        # 4) 02:10..02:50 (both endpoints inside nonexistent gap -> empty window)
        ep4 = await engine.stop_ephemeris("atm", "ST_1", date="2026-03-29", start_time="02:10", end_time="02:50")
        assert ep4["departures"] == []
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_extreme_dates_huge_gtfs_hours_and_int64_overflow_safety(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 1) _format_ymd always zero-pads 4-digit years
    assert _format_ymd(date(5, 3, 7)) == "00050307"
    assert _format_ymd(date(2026, 12, 24)) == "20261224"

    # 2) parse_gtfs_time caps hours at 999
    assert parse_gtfs_time("999:59:59") == 999 * 3600 + 59 * 60 + 59
    assert parse_gtfs_time("1000:00:00") is None
    assert parse_gtfs_time("99999999999999999999999:00:00") is None

    # 3) CSV integers outside signed 64-bit SQLite range are safely discarded/defaulted
    huge_int = str(1 << 63)
    huge_neg = str(-(1 << 63) - 1)
    zip_data = _make_zip_bytes(
        {
            "stops.txt": (f"stop_id,stop_name,stop_lat,stop_lon,location_type\nST_1,Stop One,45.48,9.20,{huge_int}\n"),
            "routes.txt": (f"route_id,route_short_name,route_long_name,route_type\nR1,1,Line 1,{huge_int}\n"),
            "trips.txt": (f"route_id,service_id,trip_id,trip_headsign,direction_id\nR1,SVC,T1,Dest,{huge_neg}\n"),
            "stop_times.txt": (
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence,pickup_type,drop_off_type\n"
                f"T1,08:10:00,08:10:00,ST_1,{huge_int},{huge_int},{huge_neg}\n"
                "T1,1000:00:00,1000:00:00,ST_1,2,0,0\n"
            ),
            "calendar.txt": (
                "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                f"SVC,1,1,1,1,1,1,1,20261201,20261231\n"
                f"SVC_HUGE,{huge_int},0,0,0,0,0,0,20261201,20261231\n"
            ),
            "calendar_dates.txt": (f"service_id,date,exception_type\nSVC,20261218,{huge_int}\n"),
        }
    )
    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(200, content=zip_data))
    try:
        meta = await engine.ensure_feed("atm")
        assert meta["stops_count"] == 1
        assert meta["routes_count"] == 1
        assert meta["trips_count"] == 1

        # 0001-01-01 and 9999-12-31 are rejected with ValueError
        for extreme in ("0001-01-01", "9999-12-31"):
            with pytest.raises(ValueError, match="1900 and 9998"):
                await engine.stop_ephemeris("atm", "ST_1", date=extreme, start_time="08:00", end_time="09:00")

        # 4) OverflowError during indexing converts cleanly to UpstreamError with no leftover tmp files
        def _boom_load_stops(*args: Any, **kwargs: Any) -> None:
            raise OverflowError("Python int too large to convert to SQLite INTEGER")

        monkeypatch.setattr("tpl_lombardia_mcp.gtfs._load_stops", _boom_load_stops)
        dummy_zip = tmp_path / "overflow.zip"
        dummy_zip.write_bytes(zip_data)
        target_db = tmp_path / "overflow_out" / "atm.sqlite"
        with pytest.raises(UpstreamError, match="Failed to index GTFS archive") as exc_info:
            engine._build_sqlite_from_zip("atm", dummy_zip, target_db, {})
        assert exc_info.value.source == "gtfs:atm"
        assert list(target_db.parent.iterdir()) == []
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_missing_or_tied_stop_sequence_and_dedup_key(tmp_path: Path) -> None:
    zip_data = _make_zip_bytes(
        {
            "stops.txt": (
                "stop_id,stop_name,stop_lat,stop_lon,location_type,parent_station\n"
                "HUB,Centrale,45.48,9.20,1,\n"
                "ST_1,Centrale P1,45.48,9.20,0,HUB\n"
                "ST_2,Centrale P2,45.48,9.20,0,HUB\n"
            ),
            "routes.txt": "route_id,route_short_name,route_long_name,route_type\nR1,10,Linea 10,3\n",
            "calendar.txt": (
                "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                "ALL,1,1,1,1,1,1,1,20261201,20261231\n"
            ),
            "trips.txt": (
                "route_id,service_id,trip_id,trip_headsign\n"
                "R1,ALL,T_MISSING_SEQ,Capolinea\n"
                "R1,ALL,T_TIED_MAX,Capolinea\n"
            ),
            "stop_times.txt": (
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                # Missing stop_sequence on both rows -> both default to 0, min==max -> max_stop_seq must be NULL
                "T_MISSING_SEQ,08:05:00,08:05:00,ST_1,\n"
                "T_MISSING_SEQ,08:10:00,08:10:00,ST_2,\n"
                # Tied max stop_sequence (1, 2, 2) -> max_seq_count=2 -> max_stop_seq must be NULL
                "T_TIED_MAX,08:15:00,08:15:00,ST_1,1\n"
                "T_TIED_MAX,08:20:00,08:20:00,ST_1,2\n"
                "T_TIED_MAX,08:25:00,08:25:00,ST_2,2\n"
            ),
        }
    )
    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(200, content=zip_data))
    try:
        await engine.ensure_feed("atm")
        db_path = http.config.cache_dir / "atm.sqlite"
        conn = _open_sqlite(db_path, readonly=True)
        try:
            rows = dict(conn.execute("SELECT trip_id, max_stop_seq FROM trips").fetchall())
            assert rows["T_MISSING_SEQ"] is None
            assert rows["T_TIED_MAX"] is None
        finally:
            conn.close()

        # All 5 rows across HUB's child stops must be returned (neither dropped as terminus nor collapsed by dedup)
        ep = await engine.stop_ephemeris("atm", "HUB", date="2026-12-18", start_time="08:00", end_time="09:00")
        assert ep["count"] == 5
        assert [d["departure_time"] for d in ep["departures"]] == [
            "08:05:00",
            "08:10:00",
            "08:15:00",
            "08:20:00",
            "08:25:00",
        ]
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_include_arrivals_with_null_departure_time(tmp_path: Path) -> None:
    zip_data = _make_zip_bytes(
        {
            "stops.txt": (
                "stop_id,stop_name,stop_lat,stop_lon,location_type\n"
                "ST_A,Milano Centrale,45.4859,9.2043,0\n"
                "ST_B,Bergamo,45.6908,9.6754,0\n"
            ),
            "routes.txt": "route_id,route_short_name,route_long_name,route_type\nR1,RE2,Milano-Bergamo,2\n",
            "calendar.txt": (
                "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                "ALL,1,1,1,1,1,1,1,20261201,20261231\n"
            ),
            "trips.txt": "route_id,service_id,trip_id,trip_headsign\nR1,ALL,T1,Bergamo\n",
            "stop_times.txt": (
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                "T1,08:05:00,08:05:00,ST_A,1\n"
                # Terminus with arrival_time populated and departure_time blank
                "T1,08:53:00,,ST_B,2\n"
            ),
        }
    )
    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(200, content=zip_data))
    try:
        ep_default = await engine.stop_ephemeris("atm", "ST_B", date="2026-12-18", start_time="08:00", end_time="09:00")
        assert ep_default["count"] == 0

        ep_arr = await engine.stop_ephemeris(
            "atm",
            "ST_B",
            date="2026-12-18",
            start_time="08:00",
            end_time="09:00",
            include_arrivals=True,
        )
        assert ep_arr["count"] == 1
        item = ep_arr["departures"][0]
        assert item["trip_id"] == "T1"
        assert item["departure_time"] is None
        assert item["departure_datetime"] is None
        assert item["gtfs_departure_time"] is None
        assert item["arrival_time"] == "08:53:00"
        assert item["arrival_datetime"] == "2026-12-18T08:53:00+01:00"
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_invalid_calendar_rows_skipped_and_readonly_sqlite_never_creates_file(tmp_path: Path) -> None:
    zip_data = _make_zip_bytes(
        {
            "stops.txt": "stop_id,stop_name,stop_lat,stop_lon,location_type\nST_1,Duomo,45.46,9.19,0\n",
            "routes.txt": "route_id,route_short_name,route_long_name,route_type\nR1,M1,Metro 1,1\n",
            "calendar.txt": (
                "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                "SVC_VALID,1,1,1,1,1,1,1,20261210,20261220\n"
                # Reversed start_date > end_date -> must be skipped
                "SVC_REVERSED,1,1,1,1,1,1,1,20261231,20261201\n"
                # Invalid calendar date -> must be skipped
                "SVC_BAD_DATE,1,1,1,1,1,1,1,20260230,20261231\n"
                # Non-date strings that would lexicographically match -> must be skipped
                "SVC_GARBAGE,1,1,1,1,1,1,1,00000000,99999999\n"
            ),
            "trips.txt": (
                "route_id,service_id,trip_id,trip_headsign\n"
                "R1,SVC_VALID,T_VALID,Sesto\n"
                "R1,SVC_REVERSED,T_REV,Sesto\n"
                "R1,SVC_BAD_DATE,T_BAD,Sesto\n"
                "R1,SVC_GARBAGE,T_GARB,Sesto\n"
            ),
            "stop_times.txt": (
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                "T_VALID,08:10:00,08:10:00,ST_1,1\n"
                "T_REV,08:15:00,08:15:00,ST_1,1\n"
                "T_BAD,08:20:00,08:20:00,ST_1,1\n"
                "T_GARB,08:25:00,08:25:00,ST_1,1\n"
            ),
        }
    )
    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(200, content=zip_data))
    try:
        # 1) _open_sqlite(missing, readonly=True) must NOT create a 0-byte file
        missing_db = tmp_path / "does_not_exist.sqlite"
        with pytest.raises(sqlite3.OperationalError):
            _open_sqlite(missing_db, readonly=True)
        assert not missing_db.exists()

        assert engine._read_meta(missing_db) is None
        assert not missing_db.exists()

        with pytest.raises(UpstreamError):
            engine._search_sync(missing_db, "stops", "Duomo", None, None, 1.0, 10)
        assert not missing_db.exists()

        # 2) Only SVC_VALID is loaded from calendar.txt; invalid rows neither pollute bounds nor activate services
        meta = await engine.ensure_feed("atm")
        assert meta["min_date"] == "20261210"
        assert meta["max_date"] == "20261220"

        ep = await engine.stop_ephemeris("atm", "ST_1", date="2026-12-15", start_time="08:00", end_time="09:00")
        assert [d["trip_id"] for d in ep["departures"]] == ["T_VALID"]
    finally:
        await http.aclose()


def test_wall_time_utc_spring_forward_gap_pre_1970_and_post_3000() -> None:
    # Pre-1970 Rome DST spring-forward: 1966-05-22 00:00 CET -> 01:00 CEST (UTC 1966-05-21T23:00:00Z)
    pre_date = date(1966, 5, 22)
    assert _wall_time_utc(pre_date, 30 * 60, fold=0) == datetime(1966, 5, 21, 23, 0, 0, tzinfo=UTC)
    assert _wall_time_utc(pre_date, 30 * 60, fold=1) == datetime(1966, 5, 21, 22, 59, 59, tzinfo=UTC)

    # Post-3000 Rome DST spring-forward: 3050-03-31 02:00 CET -> 03:00 CEST (UTC 3050-03-31T01:00:00Z)
    post_date = date(3050, 3, 31)
    assert _wall_time_utc(post_date, 2 * 3600 + 30 * 60, fold=0) == datetime(3050, 3, 31, 1, 0, 0, tzinfo=UTC)
    assert _wall_time_utc(post_date, 2 * 3600 + 30 * 60, fold=1) == datetime(3050, 3, 31, 0, 59, 59, tzinfo=UTC)


@pytest.mark.asyncio
async def test_meta_sidecar_fallback_and_304_updates_validators_without_touching_sqlite(tmp_path: Path) -> None:
    zip_data = _sample_atm_like_zip()
    requests_seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests_seen.append(request)
        if len(requests_seen) == 1:
            return httpx.Response(
                200,
                content=zip_data,
                headers={"ETag": '"v1"', "Last-Modified": "Tue, 01 Dec 2026 22:00:20 GMT"},
            )
        if len(requests_seen) == 2:
            assert request.headers.get("if-none-match") == '"v1"'
            return httpx.Response(
                304,
                headers={"ETag": '"v2"', "Last-Modified": "Wed, 02 Dec 2026 10:00:00 GMT"},
            )
        assert request.headers.get("if-none-match") == '"v2"'
        assert request.headers.get("if-modified-since") == "Wed, 02 Dec 2026 10:00:00 GMT"
        return httpx.Response(304)

    engine, http = _make_engine(tmp_path, handler, gtfs_ttl_hours=24.0)
    try:
        meta1 = await engine.ensure_feed("atm")
        db_path = http.config.cache_dir / "atm.sqlite"
        sidecar_path = http.config.cache_dir / "atm.sqlite.meta.json"
        stat_initial = db_path.stat()

        # 1) Missing sidecar falls back cleanly to SQLite meta
        sidecar_path.unlink()
        m_missing = engine._read_meta(db_path)
        assert m_missing is not None
        assert m_missing["etag"] == '"v1"'
        assert m_missing["downloaded_at"] == meta1["downloaded_at"]

        # 2) Corrupt JSON, non-dict JSON, and mismatched downloaded_at/schema_version fall back to SQLite meta
        for bad_payload in (
            "{not-valid-json",
            "[]",
            json.dumps({"downloaded_at": "wrong", "schema_version": "2", "etag": '"stale"'}),
            json.dumps({"downloaded_at": meta1["downloaded_at"], "schema_version": "99", "etag": '"stale"'}),
            json.dumps({"downloaded_at": 123, "schema_version": "2", "etag": '"stale"'}),
        ):
            sidecar_path.write_text(bad_payload, encoding="utf-8")
            m_bad = engine._read_meta(db_path)
            assert m_bad is not None
            assert m_bad["etag"] == '"v1"'

        # 3) HTTP 304 updates ETag & Last-Modified in sidecar without touching atm.sqlite
        old_ts = (datetime.now(UTC) - timedelta(hours=48)).isoformat()
        sidecar_path.write_text(
            json.dumps(
                {
                    "checked_at": old_ts,
                    "etag": '"v1"',
                    "last_modified": "Tue, 01 Dec 2026 22:00:20 GMT",
                    "downloaded_at": meta1["downloaded_at"],
                    "schema_version": "2",
                }
            ),
            encoding="utf-8",
        )
        await engine.ensure_feed("atm")
        assert len(requests_seen) == 2
        assert db_path.stat().st_ino == stat_initial.st_ino
        assert db_path.stat().st_mtime_ns == stat_initial.st_mtime_ns
        m_after_304 = engine._read_meta(db_path)
        assert m_after_304 is not None
        assert m_after_304["etag"] == '"v2"'
        assert m_after_304["last_modified"] == "Wed, 02 Dec 2026 10:00:00 GMT"

        # 4) Force refresh sends updated ETag/Last-Modified from sidecar
        await engine.ensure_feed("atm", refresh=True)
        assert len(requests_seen) == 3
        assert db_path.stat().st_ino == stat_initial.st_ino
        assert db_path.stat().st_mtime_ns == stat_initial.st_mtime_ns
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_cross_process_file_lock_oserror_and_reread_skips_duplicate_download(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    zip_data = _sample_atm_like_zip()
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, content=zip_data)

    # 1) Lock OSError on cold cache raises UpstreamError
    engine1, http1 = _make_engine(tmp_path / "cold_lock", handler)
    try:

        def _boom_lock(lock_path: Path) -> Any:
            raise PermissionError("cannot open lock")

        monkeypatch.setattr("tpl_lombardia_mcp.gtfs._acquire_file_lock", _boom_lock)
        with pytest.raises(UpstreamError, match="Failed to acquire GTFS cache lock") as exc_info:
            await engine1.ensure_feed("atm")
        assert exc_info.value.source == "gtfs:atm"
        assert calls == 0
    finally:
        await http1.aclose()

    # 2) Lock OSError on TTL refresh falls back to stale cache (refresh=False) and raises (refresh=True)
    monkeypatch.undo()
    engine2, http2 = _make_engine(tmp_path / "stale_lock", handler, gtfs_ttl_hours=0.0)
    try:
        await engine2.ensure_feed("atm")
        assert calls == 1

        def _boom_lock2(lock_path: Path) -> Any:
            raise OSError("lock dir read-only")

        monkeypatch.setattr("tpl_lombardia_mcp.gtfs._acquire_file_lock", _boom_lock2)
        stale = await engine2.ensure_feed("atm", refresh=False)
        assert stale["cached"] is True
        assert "stale_cache_warning" in stale
        assert "Failed to acquire GTFS cache lock" in stale["stale_cache_warning"]

        with pytest.raises(UpstreamError, match="Failed to acquire GTFS cache lock"):
            await engine2.ensure_feed("atm", refresh=True)
    finally:
        await http2.aclose()

    # 3) If another process refreshed the sidecar while waiting for the file lock, re-read skips HTTP
    monkeypatch.undo()
    engine3, http3 = _make_engine(tmp_path / "peer_refresh", handler, gtfs_ttl_hours=24.0)
    try:
        calls = 0
        await engine3.ensure_feed("atm")
        assert calls == 1
        sidecar_path = http3.config.cache_dir / "atm.sqlite.meta.json"
        data = json.loads(sidecar_path.read_text(encoding="utf-8"))
        data["checked_at"] = (datetime.now(UTC) - timedelta(hours=48)).isoformat()
        sidecar_path.write_text(json.dumps(data), encoding="utf-8")

        real_acquire = _acquire_file_lock

        def _peer_refreshes_before_lock(lock_path: Path) -> Any:
            fh = real_acquire(lock_path)
            refreshed = json.loads(sidecar_path.read_text(encoding="utf-8"))
            refreshed["checked_at"] = datetime.now(UTC).isoformat()
            sidecar_path.write_text(json.dumps(refreshed), encoding="utf-8")
            return fh

        monkeypatch.setattr("tpl_lombardia_mcp.gtfs._acquire_file_lock", _peer_refreshes_before_lock)
        meta_after = await engine3.ensure_feed("atm")
        assert meta_after["cached"] is True
        assert calls == 1  # No duplicate HTTP download!
    finally:
        await http3.aclose()

    # 4) _acquire_file_lock closes fh if flock raises OSError
    monkeypatch.undo()

    class _FakeFcntl:
        LOCK_EX = 2
        LOCK_UN = 8

        @staticmethod
        def flock(fd: int, op: int) -> None:
            raise OSError("flock unsupported")

    monkeypatch.setattr("tpl_lombardia_mcp.gtfs._fcntl", _FakeFcntl)
    with pytest.raises(OSError, match="flock unsupported"):
        _acquire_file_lock(tmp_path / "fail_flock.lock")


@pytest.mark.asyncio
async def test_dst_default_2h_window_spring_forward_and_fall_back_fold(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    zip_data = _make_zip_bytes(
        {
            "stops.txt": (
                "stop_id,stop_name,stop_lat,stop_lon,location_type\n"
                "ST_1,Milano Centrale,45.4859,9.2043,0\n"
                "ST_2,Duomo,45.4642,9.1900,0\n"
            ),
            "routes.txt": "route_id,route_short_name,route_long_name,route_type\nR_N1,N1,Notturna 1,3\n",
            "calendar_dates.txt": "service_id,date,exception_type\nSVC_SP,20260329,1\nSVC_FB,20261025,1\n",
            "trips.txt": (
                "route_id,service_id,trip_id,trip_headsign\n"
                "R_N1,SVC_SP,T_SP_0030,Duomo\n"
                "R_N1,SVC_SP,T_SP_0130,Duomo\n"
                "R_N1,SVC_SP,T_SP_0315,Duomo\n"
                "R_N1,SVC_SP,T_SP_0345,Duomo\n"
                "R_N1,SVC_SP,T_SP_0430,Duomo\n"
                "R_N1,SVC_FB,T_FB_0130,Duomo\n"
                "R_N1,SVC_FB,T_FB_0230_F0,Duomo\n"
                "R_N1,SVC_FB,T_FB_0230_F1,Duomo\n"
                "R_N1,SVC_FB,T_FB_0330,Duomo\n"
            ),
            "stop_times.txt": (
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                # Spring-forward 2026-03-29 (anchor = 2026-03-28 22:00Z = 2026-03-28 23:00+01:00)
                "T_SP_0030,01:30:00,01:30:00,ST_1,1\n"  # 00:30+01:00
                "T_SP_0030,01:40:00,01:40:00,ST_2,2\n"
                "T_SP_0130,02:30:00,02:30:00,ST_1,1\n"  # 01:30+01:00
                "T_SP_0130,02:40:00,02:40:00,ST_2,2\n"
                "T_SP_0315,03:15:00,03:15:00,ST_1,1\n"  # 03:15+02:00
                "T_SP_0315,03:25:00,03:25:00,ST_2,2\n"
                "T_SP_0345,03:45:00,03:45:00,ST_1,1\n"  # 03:45+02:00
                "T_SP_0345,03:55:00,03:55:00,ST_2,2\n"
                "T_SP_0430,04:30:00,04:30:00,ST_1,1\n"  # 04:30+02:00
                "T_SP_0430,04:40:00,04:40:00,ST_2,2\n"
                # Fall-back 2026-10-25 (anchor = 2026-10-24 23:00Z = 2026-10-25 01:00+02:00)
                "T_FB_0130,00:30:00,00:30:00,ST_1,1\n"  # 01:30+02:00
                "T_FB_0130,00:40:00,00:40:00,ST_2,2\n"
                "T_FB_0230_F0,01:30:00,01:30:00,ST_1,1\n"  # 02:30+02:00 (fold=0)
                "T_FB_0230_F0,01:40:00,01:40:00,ST_2,2\n"
                "T_FB_0230_F1,02:30:00,02:30:00,ST_1,1\n"  # 02:30+01:00 (fold=1)
                "T_FB_0230_F1,02:40:00,02:40:00,ST_2,2\n"
                "T_FB_0330,03:30:00,03:30:00,ST_1,1\n"  # 03:30+01:00
                "T_FB_0330,03:40:00,03:40:00,ST_2,2\n"
            ),
        }
    )
    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(200, content=zip_data))
    try:
        # 1) Spring-forward: start_time="00:30", end_time=None -> exact 2 real hours = "03:30" (+02:00)
        ep_sp1 = await engine.stop_ephemeris("atm", "ST_1", date="2026-03-29", start_time="00:30", end_time=None)
        assert ep_sp1["window"] == {"start_time": "00:30", "end_time": "03:30", "cross_midnight": False}
        assert [d["trip_id"] for d in ep_sp1["departures"]] == ["T_SP_0030", "T_SP_0130", "T_SP_0315"]

        # 2) Spring-forward: start_time="01:30", end_time=None -> exact 2 real hours = "04:30" (+02:00)
        ep_sp2 = await engine.stop_ephemeris("atm", "ST_1", date="2026-03-29", start_time="01:30", end_time=None)
        assert ep_sp2["window"] == {"start_time": "01:30", "end_time": "04:30", "cross_midnight": False}
        assert [d["trip_id"] for d in ep_sp2["departures"]] == ["T_SP_0130", "T_SP_0315", "T_SP_0345", "T_SP_0430"]

        # 3) Fall-back fold=1: now = 02:15+01:00 (fold=1), start_time=None, end_time=None
        #    Must preserve fold=1 so it excludes past 02:30+02:00 (fold=0) and returns 02:30+01:00 + 03:30+01:00
        fixed_fb_fold1 = datetime(2026, 10, 25, 2, 15, 0, tzinfo=ROME_TZ, fold=1)
        monkeypatch.setattr("tpl_lombardia_mcp.gtfs.rome_now", lambda: fixed_fb_fold1)
        ep_fb1 = await engine.stop_ephemeris("atm", "ST_1")
        assert ep_fb1["window"] == {"start_time": "02:15", "end_time": "04:15", "cross_midnight": False}
        assert [d["trip_id"] for d in ep_fb1["departures"]] == ["T_FB_0230_F1", "T_FB_0330"]

        # 4) Fall-back fold=0: now = 01:30+02:00 (fold=0), start_time=None, end_time=None
        #    2 real elapsed hours = 02:30+01:00 (includes both 02:30 folds, excludes 03:30+01:00)
        fixed_fb_fold0 = datetime(2026, 10, 25, 1, 30, 0, tzinfo=ROME_TZ, fold=0)
        monkeypatch.setattr("tpl_lombardia_mcp.gtfs.rome_now", lambda: fixed_fb_fold0)
        ep_fb0 = await engine.stop_ephemeris("atm", "ST_1")
        assert ep_fb0["window"] == {"start_time": "01:30", "end_time": "02:30", "cross_midnight": False}
        assert [d["trip_id"] for d in ep_fb0["departures"]] == ["T_FB_0130", "T_FB_0230_F0", "T_FB_0230_F1"]
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_case_insensitive_zip_members_and_duplicate_preference(tmp_path: Path) -> None:
    # 1) Uppercase GTFS filenames inside ZIP work cleanly and ignore lowercase __macosx
    upper_zip = _make_zip_bytes(
        {
            "STOPS.TXT": "stop_id,stop_code,stop_name,stop_lat,stop_lon\nS1,10,Stazione Upper,45.5,9.1\n",
            "ROUTES.TXT": "route_id,route_short_name,route_long_name,route_type\nR1,5,Linea 5,3\n",
            "TRIPS.TXT": "route_id,service_id,trip_id,trip_headsign\nR1,SV1,T1,Centro\n",
            "STOP_TIMES.TXT": (
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence\nT1,08:15:00,08:15:00,S1,1\n"
            ),
            "CALENDAR_DATES.TXT": "service_id,date,exception_type\nSV1,20261224,1\n",
            "__macosx/STOPS.TXT": "garbage",
        }
    )
    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(200, content=upper_zip))
    try:
        ep = await engine.stop_ephemeris("atm", "S1", date="2026-12-24", start_time="08:00", end_time="09:00")
        assert ep["stop"]["stop_name"] == "Stazione Upper"
        assert ep["count"] == 1
        assert ep["departures"][0]["route_short_name"] == "5"
    finally:
        await http.aclose()

    # 2) Duplicate preference: exact lowercase beats uppercase at same depth; shallower depth beats deeper
    dup_zip = _make_zip_bytes(
        {
            "STOPS.TXT": "upper root",
            "stops.txt": "lower root",
            "sub/routes.txt": "lower sub",
            "ROUTES.TXT": "upper root",
            "__macosx/trips.txt": "ignored",
            "a/b/trips.txt": "too deep",
        }
    )
    with zipfile.ZipFile(io.BytesIO(dup_zip), "r") as zf:
        selected = _select_whitelisted_members(zf)
        assert selected["stops.txt"].filename == "stops.txt"
        assert selected["routes.txt"].filename == "ROUTES.TXT"
        assert "trips.txt" not in selected


@pytest.mark.asyncio
async def test_search_strict_proximity_scoping_and_default_radius(tmp_path: Path) -> None:
    zip_data = _sample_atm_like_zip()
    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(200, content=zip_data))
    try:
        # radius_km without coords -> ValueError
        with pytest.raises(ValueError, match="radius_km requires both lat and lon"):
            await engine.search("atm", kind="stops", radius_km=1.0)

        # kind="routes" with lat/lon or radius_km -> ValueError
        with pytest.raises(ValueError, match="applies only when kind='stops'"):
            await engine.search("atm", kind="routes", lat=45.4642, lon=9.1900)
        with pytest.raises(ValueError, match="applies only when kind='stops'"):
            await engine.search("atm", kind="routes", radius_km=1.0)
        with pytest.raises(ValueError, match="applies only when kind='stops'"):
            await engine.search("atm", kind="routes", lat=45.4642, lon=9.1900, radius_km=1.0)

        # Invalid radius_km still fails validation first even for kind="routes"
        with pytest.raises(ValueError, match="radius_km must be > 0"):
            await engine.search("atm", kind="routes", radius_km=0.0)

        # kind="stops" with coords and radius_km=None defaults to 1.0 km
        res = await engine.search("atm", kind="stops", lat=45.4642, lon=9.1900)
        assert [s["stop_id"] for s in res["results"]] == ["ST_DUOMO"]
        assert res["results"][0]["distance_km"] == 0.0
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_ephemeris_integer_stop_and_route_short_name_and_bool_rejected(tmp_path: Path) -> None:
    zip_data = _make_zip_bytes(
        {
            "stops.txt": (
                "stop_id,stop_code,stop_name,stop_lat,stop_lon,location_type\n"
                "10001,10001,Piazzale Lotto,45.4795,9.1432,0\n"
                "10002,10002,Viale Serra,45.4850,9.1490,0\n"
            ),
            "routes.txt": (
                "route_id,route_short_name,route_long_name,route_type\n"
                "R90,90,Circolare Destra,11\n"
                "R91,91,Circolare Sinistra,11\n"
            ),
            "calendar.txt": (
                "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
                "ALL,1,1,1,1,1,1,1,20261201,20261231\n"
            ),
            "trips.txt": ("route_id,service_id,trip_id,trip_headsign\nR90,ALL,T90,Lodi M3\nR91,ALL,T91,Lotto M1 M5\n"),
            "stop_times.txt": (
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                "T90,08:10:00,08:10:00,10001,1\n"
                "T90,08:15:00,08:15:00,10002,2\n"
                "T91,08:12:00,08:12:00,10001,1\n"
                "T91,08:17:00,08:17:00,10002,2\n"
            ),
        }
    )
    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(200, content=zip_data))
    try:
        ep = await engine.stop_ephemeris(
            "atm",
            10001,
            date="2026-12-18",
            start_time="08:00",
            end_time="09:00",
            route_short_name=90,
        )
        assert ep["stop"]["stop_id"] == "10001"
        assert ep["route_filter"] == "90"
        assert ep["count"] == 1
        assert ep["departures"][0]["trip_id"] == "T90"

        for bad_bool in (True, False):
            with pytest.raises(ValueError, match="not a boolean"):
                await engine.stop_ephemeris("atm", bad_bool)
            with pytest.raises(ValueError, match="not a boolean"):
                await engine.stop_ephemeris("atm", 10001, route_short_name=bad_bool)

        with pytest.raises(ValueError, match="route_short_name must be a string or integer"):
            await engine.stop_ephemeris("atm", 10001, route_short_name=3.14)  # type: ignore[arg-type]
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_uncovered_branches_route_types_minimal_zip_feed_info_checked_at_and_haversine(
    tmp_path: Path,
) -> None:
    # 1) route_type_label extended ranges and unknown/None
    assert route_type_label(None) == "unknown"
    assert route_type_label(150) == "rail"
    assert route_type_label(250) == "coach"
    assert route_type_label(450) == "urban_rail"
    assert route_type_label(750) == "bus"
    assert route_type_label(850) == "trolleybus"
    assert route_type_label(950) == "tram"
    assert route_type_label(1050) == "ferry"
    assert route_type_label(1250) == "ferry"
    assert route_type_label(1350) == "aerial_lift"
    assert route_type_label(1450) == "funicular"
    assert route_type_label(9999) == "unknown"

    # 2) Missing required stops.txt or routes.txt raises UpstreamError
    for incomplete in (
        {"stops.txt": "stop_id,stop_name\nS1,A\n"},
        {"routes.txt": "route_id,route_short_name\nR1,1\n"},
    ):
        incomplete_zip = _make_zip_bytes(incomplete)
        eng_inc, http_inc = _make_engine(
            tmp_path / f"inc_{len(incomplete)}_{next(iter(incomplete))}",
            lambda req, data=incomplete_zip: httpx.Response(200, content=data),
        )
        try:
            with pytest.raises(UpstreamError, match=r"missing required stops\.txt or routes\.txt"):
                await eng_inc.ensure_feed("atm")
        finally:
            await http_inc.aclose()

    # 3) Absent trips.txt/stop_times.txt + feed_info.txt date fallback + Haversine bounding-box corner exclusion
    # Center at (45.0, 9.0), radius_km=1.0 -> lat_delta ~0.00904, lon_delta ~0.01270.
    # Corner at (+0.008, +0.011) is inside bounding box but ~1.24 km away (> 1.0 km Haversine)!
    minimal_zip = _make_zip_bytes(
        {
            "stops.txt": (
                "stop_id,stop_name,stop_lat,stop_lon,location_type\n"
                "ST_CENTER,Center,45.0000,9.0000,0\n"
                "ST_CORNER,Box Corner,45.0080,9.0110,0\n"
            ),
            "routes.txt": "route_id,route_short_name,route_long_name,route_type\nR1,1,Line 1,3\n",
            "feed_info.txt": (
                "feed_publisher_name,feed_start_date,feed_end_date,feed_version\nTestPub,20260101,20261231,1.0\n"
            ),
        }
    )
    engine, http = _make_engine(tmp_path / "minimal", lambda req: httpx.Response(200, content=minimal_zip))
    try:
        meta = await engine.ensure_feed("atm")
        assert meta["trips_count"] == 0
        assert meta["min_date"] == "20260101"
        assert meta["max_date"] == "20261231"

        # Haversine excludes ST_CORNER despite being inside SQL bounding box
        geo = await engine.search("atm", kind="stops", lat=45.0, lon=9.0, radius_km=1.0)
        assert [s["stop_id"] for s in geo["results"]] == ["ST_CENTER"]

        # _is_fresh edge cases: blank checked_at, malformed checked_at, naive checked_at (assumed UTC)
        assert engine._is_fresh({"schema_version": "2", "checked_at": ""}) is False
        assert engine._is_fresh({"schema_version": "2", "checked_at": "not-an-iso-ts"}) is False
        naive_recent = datetime.now(UTC).replace(tzinfo=None).isoformat()
        assert engine._is_fresh({"schema_version": "2", "checked_at": naive_recent}) is True
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_search_rejects_non_str_query_upfront_without_io(tmp_path: Path) -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(500)

    engine, http = _make_engine(tmp_path, handler)
    try:
        for bad_query in (123, True, ["Duomo"], {"q": "Duomo"}):
            with pytest.raises(ValueError, match="query must be a string or None"):
                await engine.search("atm", query=bad_query)  # type: ignore[arg-type]
        assert calls == 0
    finally:
        await http.aclose()
