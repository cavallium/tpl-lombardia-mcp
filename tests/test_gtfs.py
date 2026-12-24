"""Unit tests for the lazy local GTFS static & ephemeris engine (zero network calls)."""

from __future__ import annotations

import asyncio
import io
import sqlite3
import zipfile
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest

from tpl_lombardia_mcp.config import GTFS_FEEDS, ROME_TZ, Config
from tpl_lombardia_mcp.gtfs import (
    GtfsEngine,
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
            f"{prefix}agency_id,agency_name,agency_url,agency_timezone\n"
            "ATM,ATM Milano,https://www.atm.it,Europe/Rome\n"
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
            "shape_id,shape_pt_lat,shape_pt_lon,shape_pt_sequence\n"
            "SH1,45.4859,9.2043,1\n"
            "SH1,45.4642,9.1900,2\n"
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
            "route_id,agency_id,route_short_name,route_long_name,route_type\n"
            "RE2,1,RE2,Bergamo-Pioltello-Milano,2\n"
        ),
        "calendar_dates.txt": (
            "service_id,date,exception_type\n"
            "SVC_1,20261213,1\n"
            "SVC_1,20261224,1\n"
            "SVC_1,20271211,1\n"
        ),
        "trips.txt": (
            "route_id,service_id,trip_id,trip_headsign,direction_id\n"
            "RE2,SVC_1,T_RE2_1,Bergamo,0\n"
        ),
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
            "route_id,service_id,trip_id,trip_headsign,direction_id\n"
            "IT9901,DAILY,TRIP_9901,Roma Termini,0\n"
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
        leftovers = [p.name for p in http.config.cache_dir.iterdir()]
        assert leftovers == ["atm.sqlite"]

        conn = sqlite3.connect(str(db_path))
        try:
            journal_mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
            assert journal_mode.lower() == "delete"

            tables = {
                row[0]
                for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
            }
            assert "shapes" not in tables
            assert {"meta", "agency", "stops", "routes", "trips", "stop_times", "calendar", "calendar_dates"} <= tables

            indexes = {
                row[0]: row[1]
                for row in conn.execute(
                    "SELECT name, sql FROM sqlite_master WHERE type='index' AND sql IS NOT NULL"
                ).fetchall()
            }
            index_sql_all = " ".join(indexes.values()).lower()
            assert (
                "stop_times(stop_id, departure_sec)" in index_sql_all
                or "stop_times (stop_id, departure_sec)" in index_sql_all
            )
            # Ensure NO unused stop_times(trip_id) index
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
        inode_before = db_path.stat().st_ino

        # Backdate checked_at to force TTL expiry
        old_ts = (datetime.now(ROME_TZ) - timedelta(hours=48)).isoformat()
        conn = sqlite3.connect(str(db_path))
        conn.execute("UPDATE meta SET value = ? WHERE key = 'checked_at'", (old_ts,))
        conn.commit()
        conn.close()

        meta2 = await engine.ensure_feed("atm")
        assert len(requests_seen) == 2
        assert db_path.stat().st_ino == inode_before  # Same SQLite file, not rebuilt!
        assert meta2["checked_at"] != old_ts
        assert meta2["downloaded_at"] == meta1["downloaded_at"]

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
        db_path = http.config.cache_dir / "atm.sqlite"
        old_ts = (datetime.now(ROME_TZ) - timedelta(hours=48)).isoformat()
        conn = sqlite3.connect(str(db_path))
        conn.execute("UPDATE meta SET value = ? WHERE key = 'checked_at'", (old_ts,))
        conn.commit()
        conn.close()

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

        # Ensure zero leftover temp files or corrupt final DB
        if http.config.cache_dir.exists():
            assert list(http.config.cache_dir.iterdir()) == []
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
            assert list(http.config.cache_dir.iterdir()) == []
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
async def test_unknown_feed_id_raises_upstream_error(tmp_path: Path) -> None:
    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(500))
    try:
        with pytest.raises(UpstreamError) as exc_info:
            await engine.ensure_feed("nonexistent")
        assert exc_info.value.source == "gtfs"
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
            assert list(http1.config.cache_dir.iterdir()) == []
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
                "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
                "T1,09:00:00,09:00:00,S1,1\n"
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

        with pytest.raises(UpstreamError):
            await engine.search("atm", kind="trips")
        with pytest.raises(UpstreamError):
            await engine.search("atm", kind="stops", lat=45.4)
        with pytest.raises(UpstreamError):
            await engine.search("atm", kind="stops", lat=45.4, lon=9.2, radius_km=0)
        with pytest.raises(UpstreamError):
            await engine.stop_ephemeris("atm", "ST_CENTRALE", date="not-a-date")
        with pytest.raises(UpstreamError):
            await engine.stop_ephemeris("atm", "ST_CENTRALE", start_time="25:00")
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
            assert list(http1.config.cache_dir.iterdir()) == []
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
            assert list(http3.config.cache_dir.iterdir()) == []
    finally:
        await http3.aclose()


@pytest.mark.asyncio
async def test_corrupt_sqlite_during_query_and_touch_raises_upstream_error(tmp_path: Path) -> None:
    engine, http = _make_engine(tmp_path, lambda req: httpx.Response(200, content=_sample_atm_like_zip()))
    try:
        corrupt_db = tmp_path / "corrupt.sqlite"
        corrupt_db.write_bytes(b"not a valid sqlite database file")

        with pytest.raises(UpstreamError) as touch_exc:
            engine._touch_checked_at(corrupt_db, '"e1"', None)
        assert touch_exc.value.source == "gtfs"

        with pytest.raises(UpstreamError) as search_exc:
            engine._search_sync(corrupt_db, "stops", "Duomo", None, None, 1.0, 10)
        assert search_exc.value.source == "gtfs"

        with pytest.raises(UpstreamError) as eph_exc:
            engine._ephemeris_sync(
                corrupt_db,
                "ST_CENTRALE",
                datetime(2026, 12, 18, tzinfo=ROME_TZ).date(),
                8 * 3600,
                9 * 3600,
                None,
                10,
            )
        assert eph_exc.value.source == "gtfs"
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
        assert schema_after == "1"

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
