"""Integration and unit tests for the tpl-lombardia-mcp server and all 15 MCP tools."""

from __future__ import annotations

import asyncio
import io
import json
import zipfile
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from urllib.parse import unquote

import httpx
import pytest
from mcp.client.session import ClientSession
from mcp.shared.memory import create_client_server_memory_streams

from tpl_lombardia_mcp.config import ROME_TZ, Config
from tpl_lombardia_mcp.http_client import HttpClient
from tpl_lombardia_mcp.server import _parse_rome_datetime, create_server

EXPECTED_TOOL_NAMES = {
    "list_coverage",
    "plan_lombardia_trip",
    "search_lombardia_stops",
    "get_lombardia_stop_timetable",
    "search_rail_stations",
    "get_station_board",
    "get_train_status",
    "plan_rail_trip",
    "get_trenord_direttrici",
    "get_bus_realtime",
    "get_apam_realtime",
    "get_bikemi_stations",
    "get_lombardia_alerts",
    "gtfs_search",
    "gtfs_stop_ephemeris",
}


def _make_sample_gtfs_zip() -> bytes:
    """Build a minimal valid in-memory GTFS ZIP for deterministic tests."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(
            "agency.txt",
            "agency_id,agency_name,agency_url,agency_timezone\n"
            "ATM,ATM Milano,https://www.atm.it,Europe/Rome\n",
        )
        zf.writestr(
            "stops.txt",
            "stop_id,stop_code,stop_name,stop_lat,stop_lon,location_type,parent_station\n"
            "ST_DUOMO,DUO,Duomo M1 M3,45.4642,9.1900,1,\n"
            "ST_DUOMO_1,DUO1,Duomo M1 dir. Rho,45.4643,9.1901,0,ST_DUOMO\n",
        )
        zf.writestr(
            "routes.txt",
            "route_id,agency_id,route_short_name,route_long_name,route_type\n"
            "R_M1,ATM,M1,Sesto FS - Rho Fieramilano,1\n",
        )
        zf.writestr(
            "calendar.txt",
            "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
            "SVC_ALL,1,1,1,1,1,1,1,20261201,20270131\n",
        )
        zf.writestr(
            "trips.txt",
            "route_id,service_id,trip_id,trip_headsign,direction_id\n"
            "R_M1,SVC_ALL,T_M1_1,Rho Fieramilano,0\n",
        )
        zf.writestr(
            "stop_times.txt",
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
            "T_M1_1,08:15:00,08:15:00,ST_DUOMO_1,1\n",
        )
    return buf.getvalue()


SAMPLE_GTFS_ZIP = _make_sample_gtfs_zip()

SAMPLE_ATM_HTML = """
<html><body>
  <span id="M1_Stato">Regolare</span>
  <span id="M2_Stato">Regolare</span>
  <span id="M3_Stato">Rallentamenti</span>
  <span id="M4_Stato">Regolare</span>
  <span id="M5_Stato">Regolare</span>
</body></html>
"""

SAMPLE_RSS_XML = """<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel><title>Alerts</title>
  <item>
    <title>Deviazione linea 1</title>
    <description>&lt;p&gt;Lavori in corso&lt;/p&gt;</description>
    <link>https://example.invalid/alert/1</link>
    <pubDate>Thu, 24 Dec 2026 08:00:00 +0100</pubDate>
    <linea>Z201</linea>
  </item>
</channel></rss>
"""


def _build_mock_handler(recorded_urls: list[str] | None = None, *, fail_trenord: bool = False):
    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if recorded_urls is not None:
            recorded_urls.append(url)

        # Muoversi in Lombardia
        if url.endswith("/planner/api/stopsArea"):
            return httpx.Response(
                200,
                json=[
                    {"code": "100", "stopArea": "Milano Duomo", "x": "9.1900", "y": "45.4642"},
                    {"code": "200", "stopArea": "Bergamo", "x": "9.6753", "y": "45.6906"},
                ],
            )
        if url.endswith("/planner/api/solutions"):
            return httpx.Response(
                200,
                json=[
                    {
                        "departure": "Milano Duomo",
                        "departureTime": "14:00",
                        "arrival": "Bergamo",
                        "arrivalTime": "15:10",
                        "duration": "01:10",
                        "exchangesNumber": 1,
                        "transports": "Metro, Treno",
                        "sections": [
                            {
                                "transport": "2",
                                "transportDescription": "Metro",
                                "line": "M3",
                                "manager": "ATM",
                                "departure": "Duomo M3",
                                "departureTime": "14:00",
                                "arrival": "Centrale FS",
                                "arrivalTime": "14:10",
                                "duration": "00:10",
                                "stops": [{"stop": "Duomo"}, {"stop": "Centrale FS"}],
                            }
                        ],
                    }
                ],
            )
        if url.endswith("/planner/api/stopsTimeTables"):
            return httpx.Response(
                200,
                json=[
                    {
                        "time": "14:05",
                        "line": "M1",
                        "transport": "2",
                        "start": "Sesto 1 Maggio FS",
                        "principalStops": [{"time": "14:05", "stop": "Duomo"}, {"time": "14:30", "stop": "Rho"}],
                    }
                ],
            )
        if url.endswith("/planner/api/info"):
            return httpx.Response(200, json={"notices": [{"title": "Sciopero", "description": "Avviso regionale"}]})

        # ViaggiaTreno & Trenord & LeFrecce
        if "/elencoStazioni/1" in url:
            return httpx.Response(
                200,
                json=[
                    {
                        "codiceStazione": "S01700",
                        "lat": 45.4859,
                        "lon": 9.2043,
                        "localita": {"id": "S01700", "nomeLungo": "MILANO CENTRALE", "nomeBreve": "MI CENTRALE"},
                    },
                    {
                        "codiceStazione": "S01066",
                        "lat": 45.4682,
                        "lon": 9.1764,
                        "localita": {"id": "S01066", "nomeLungo": "MILANO CADORNA", "nomeBreve": "MI CADORNA"},
                    },
                ],
            )
        if url.endswith("/store-api/stations"):
            return httpx.Response(
                200,
                json=[
                    {
                        "CodiceMIR": "S01066",
                        "NomeGeoStazioni": "Milano Cadorna",
                        "Comune": "Milano",
                        "Prov": "MI",
                        "Regione": "Lombardia",
                        "Direttrici": ["D001", "D021"],
                        "tariff_zone": "MI1",
                        "Location": {"coordinates": [9.1764, 45.4682]},
                    }
                ],
            )
        if "/partenze/" in url or "/arrivi/" in url:
            return httpx.Response(
                200,
                json=[
                    {
                        "numeroTreno": 2227,
                        "categoria": "REG",
                        "destinazione": "BERGAMO",
                        "origine": "MILANO CENTRALE",
                        "codOrigine": "S01700",
                        "compOrarioPartenza": "13:20",
                        "compOrarioArrivo": "14:08",
                        "ritardo": 2,
                        "binarioProgrammatoPartenzaDescrizione": "6",
                        "binarioEffettivoPartenzaDescrizione": "6",
                        "circolante": True,
                        "inStazione": False,
                        "provvedimento": 0,
                    }
                ],
            )
        if "/cercaNumeroTrenoTrenoAutocomplete/" in url:
            return httpx.Response(200, text="2227 - MILANO CENTRALE - 24/12/26|2227-S01700-1798066800000\n")
        if "/andamentoTreno/" in url:
            return httpx.Response(
                200,
                json={
                    "numeroTreno": 2227,
                    "categoria": "REG",
                    "origine": "MILANO CENTRALE",
                    "idOrigine": "S01700",
                    "destinazione": "BERGAMO",
                    "idDestinazione": "S01529",
                    "compOrarioPartenza": "13:20",
                    "compOrarioArrivo": "14:08",
                    "ritardo": 3,
                    "circolante": True,
                    "nonPartito": False,
                    "provvedimento": 0,
                    "stazioneUltimoRilevamento": "PIOLTELLO LIMITO",
                    "oraUltimoRilevamento": 1798115400000,
                    "fermate": [
                        {
                            "stazione": "MILANO CENTRALE",
                            "id": "S01700",
                            "tipoFermata": "P",
                            "partenza_teorica": 1798114800000,
                            "partenzaReale": 1798114980000,
                            "ritardoPartenza": 3,
                            "binarioProgrammatoPartenzaDescrizione": "6",
                            "binarioEffettivoPartenzaDescrizione": "6",
                        }
                    ],
                },
            )
        if "/locations/search" in url:
            name_q = request.url.params.get("name", "")
            loc_id = 830001700 if "milano" in name_q.lower() else 830001529
            return httpx.Response(200, json=[{"id": loc_id, "name": name_q}])
        if url.endswith("/ticket/solutions"):
            return httpx.Response(
                200,
                json={
                    "solutions": [
                        {
                            "solution": {
                                "origin": "Milano Centrale",
                                "destination": "Bergamo",
                                "departureTime": "2026-12-24T14:00:00+01:00",
                                "arrivalTime": "2026-12-24T14:48:00+01:00",
                                "duration": "00h 48m",
                                "status": "SALEABLE",
                                "price": {"amount": 6.0, "currency": "EUR", "hideAmount": False},
                                "nodes": [
                                    {
                                        "origin": "Milano Centrale",
                                        "destination": "Bergamo",
                                        "departureTime": "2026-12-24T14:00:00+01:00",
                                        "arrivalTime": "2026-12-24T14:48:00+01:00",
                                        "train": {
                                            "acronym": "REG",
                                            "name": "2227",
                                            "description": "Regionale 2227",
                                            "denomination": "Trenord",
                                        },
                                    }
                                ],
                            }
                        }
                    ]
                },
            )
        if "/mia/direttrici/" in url:
            if fail_trenord:
                return httpx.Response(500, text="Internal Server Error")
            return httpx.Response(
                200,
                json=[
                    {
                        "code": "D001",
                        "descrizione": "Milano - Bergamo",
                        "alert": True,
                        "severity_code": 1,
                        "news": [
                            {
                                "title": "Rallentamenti",
                                "description": "<p>Ritardi fino a 10 minuti</p>",
                                "updatedAt": "2026-12-24T12:00:00+01:00",
                            }
                        ],
                    }
                ],
            )

        # BusOne GTFS-RT
        if "proxy.busone.app" in url and url.endswith("trip-updates.json"):
            return httpx.Response(
                200,
                json={
                    "header": {"timestamp": 1798115000},
                    "entity": [
                        {
                            "id": "tu-1",
                            "trip_update": {
                                "trip": {"trip_id": "TRIP1", "route_id": "LINE1"},
                                "delay": 120,
                                "stop_time_update": [{"stop_id": "STOP1", "arrival": {"delay": 120}}],
                            },
                        }
                    ],
                },
            )
        if "proxy.busone.app" in url and url.endswith("vehicle-positions.json"):
            return httpx.Response(
                200,
                json={
                    "header": {"timestamp": 1798115000},
                    "entity": [
                        {
                            "id": "vp-1",
                            "vehicle": {
                                "trip": {"trip_id": "TRIP1", "route_id": "LINE1"},
                                "vehicle": {"id": "BUS42", "label": "42"},
                                "position": {"latitude": 45.5416, "longitude": 10.2118},
                                "timestamp": 1798115000,
                            },
                        }
                    ],
                },
            )

        # APAM Mantova
        if "apam.it/it/autocomplete-stop" in url:
            return httpx.Response(
                200,
                json={"results": [{"code": "MN01", "name": "Mantova FS", "lat": 45.158, "lng": 10.783}]},
            )
        if "apam.it/it/mappa/get-incoming-trips" in url:
            return httpx.Response(
                200,
                json=[
                    {
                        "routeShortName": "4C",
                        "routeLongName": "Stazione - Centro",
                        "arrivalTime": {"h": 0, "i": 5, "s": 0},
                        "tripid": "APAM_T1",
                    }
                ],
            )

        # BikeMi GBFS
        if url.endswith("station_information.json"):
            return httpx.Response(
                200,
                json={
                    "data": {
                        "stations": [
                            {
                                "station_id": "1",
                                "name": "Duomo",
                                "address": "Piazza del Duomo",
                                "lat": 45.4642,
                                "lon": 9.1900,
                            }
                        ]
                    }
                },
            )
        if url.endswith("station_status.json"):
            return httpx.Response(
                200,
                json={
                    "last_updated": 1798115000,
                    "data": {
                        "stations": [
                            {
                                "station_id": "1",
                                "num_bikes_available": 12,
                                "num_docks_available": 8,
                                "is_renting": 1,
                                "is_returning": 1,
                            }
                        ]
                    },
                },
            )

        # Alerts: ATM, Autoguidovie, Navigazione Laghi
        if url.startswith("https://alert.atm.it/"):
            return httpx.Response(
                200,
                json={"id": 1, "alert_title": "Avviso ATM", "alert_text": "<p>Orario festivo</p>"},
            )
        if "atm.it/it/Pagine/default.aspx" in url:
            return httpx.Response(200, text=SAMPLE_ATM_HTML)
        if "PublishingRSS.aspx" in url or "autoguidovie.it/rss" in url:
            return httpx.Response(200, text=SAMPLE_RSS_XML)
        if "navigazionelaghi.it/wp-json/wp/v2/avvisi" in url:
            return httpx.Response(
                200,
                json=[
                    {
                        "id": 99,
                        "date": "2026-12-24T09:00:00",
                        "link": "https://www.navigazionelaghi.it/avviso/99",
                        "title": {"rendered": "Lago di Como"},
                        "excerpt": {"rendered": "<p>Corse regolari</p>"},
                        "content": {"rendered": "<p>Servizio regolare</p>"},
                    }
                ],
            )

        # Static GTFS ZIP
        if url.endswith("gtfs.zip") or url.endswith("google_transit.zip") or "3z4k-mxz9" in url:
            return httpx.Response(
                200,
                content=SAMPLE_GTFS_ZIP,
                headers={"ETag": '"v1"', "Content-Type": "application/zip"},
            )

        return httpx.Response(404, text=f"Unmocked URL: {url}")

    return handler


@asynccontextmanager
async def _open_session(
    tmp_path: Path,
    *,
    enable_busone: bool = True,
    fail_trenord: bool = False,
    recorded_urls: list[str] | None = None,
) -> AsyncIterator[tuple[ClientSession, HttpClient]]:
    cfg = Config(cache_dir=tmp_path / "cache", enable_busone=enable_busone)
    transport = httpx.MockTransport(_build_mock_handler(recorded_urls, fail_trenord=fail_trenord))
    async_client = httpx.AsyncClient(transport=transport)
    http = HttpClient(cfg, client=async_client)
    server = create_server(cfg, http_client=http)

    async with create_client_server_memory_streams() as (client_streams, server_streams):
        c_read, c_write = client_streams
        s_read, s_write = server_streams
        server_task = asyncio.create_task(
            server._lowlevel_server.run(
                s_read,
                s_write,
                server._lowlevel_server.create_initialization_options(),
            )
        )
        try:
            async with ClientSession(c_read, c_write) as session:
                await session.initialize()
                yield session, http
        finally:
            server_task.cancel()
            try:
                await server_task
            except asyncio.CancelledError:
                pass
            await async_client.aclose()


async def _call_json(session: ClientSession, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    result = await session.call_tool(name, arguments)
    assert not result.is_error, f"Tool {name} returned MCP is_error=True: {result}"
    assert result.content, f"Tool {name} returned empty content"
    text = result.content[0].text  # type: ignore[union-attr]
    parsed = json.loads(text)
    assert isinstance(parsed, dict)
    return parsed


@pytest.mark.asyncio
async def test_list_tools_exact_15(tmp_path: Path) -> None:
    cfg = Config(cache_dir=tmp_path / "cache")
    server = create_server(cfg)

    direct_tools = await server.list_tools()
    direct_names = {t.name for t in direct_tools}
    assert len(direct_tools) == 15
    assert direct_names == EXPECTED_TOOL_NAMES

    async with _open_session(tmp_path) as (session, _http):
        listed = await session.list_tools()
        assert len(listed.tools) == 15
        assert {t.name for t in listed.tools} == EXPECTED_TOOL_NAMES


@pytest.mark.asyncio
async def test_all_15_tools_end_to_end(tmp_path: Path) -> None:
    async with _open_session(tmp_path) as (session, _http):
        # 1. list_coverage
        cov = await _call_json(session, "list_coverage", {"include_cache_status": True})
        assert cov["busone_enabled"] is True
        assert len(cov["gtfs_feeds"]) == 10
        assert len(cov["busone_rt_feeds"]) == 5
        assert len(cov["operator_coverage"]) >= 15

        cov_no_cache = await _call_json(session, "list_coverage", {"include_cache_status": False})
        assert len(cov_no_cache["gtfs_feeds"]) == 10
        assert "cached" not in cov_no_cache["gtfs_feeds"][0]

        # 2. plan_lombardia_trip
        trip = await _call_json(
            session,
            "plan_lombardia_trip",
            {"origin": "Milano Duomo", "destination": "Bergamo", "date": "2026-12-24", "time": "14:00"},
        )
        assert trip["source"] == "muoversi"
        assert trip["count"] == 1

        # 3. search_lombardia_stops
        stops = await _call_json(session, "search_lombardia_stops", {"query": "Duomo", "kind": "stops"})
        assert stops["source"] == "muoversi"
        assert stops["count"] == 2

        # 4. get_lombardia_stop_timetable
        tt = await _call_json(
            session,
            "get_lombardia_stop_timetable",
            {"stop": "Milano Duomo", "date": "2026-12-24", "time": "14:00"},
        )
        assert tt["source"] == "muoversi"
        assert tt["count"] == 1
        assert tt["departures"][0]["line"] == "M1"

        # 5. search_rail_stations
        rail_st = await _call_json(session, "search_rail_stations", {"query": "Cadorna"})
        assert rail_st["count"] == 1
        assert rail_st["stations"][0]["station_id"] == "S01066"

        # 6. get_station_board
        board = await _call_json(
            session,
            "get_station_board",
            {"station": "S01700", "board_type": "departures", "date": "2026-12-24", "time": "13:15"},
        )
        assert board["station_id"] == "S01700"
        assert board["count"] == 1
        assert board["trains"][0]["train_number"] == "2227"

        # 7. get_train_status
        train = await _call_json(session, "get_train_status", {"train_number": "2227"})
        assert train["train_number"] == "2227"
        assert train["delay_minutes"] == 3
        assert len(train["stops"]) == 1

        # 8. plan_rail_trip
        rail_trip = await _call_json(
            session,
            "plan_rail_trip",
            {"origin": "Milano Centrale", "destination": "Bergamo", "date": "2026-12-24", "time": "14:00"},
        )
        assert rail_trip["source"] == "lefrecce"
        assert rail_trip["count"] == 1
        assert rail_trip["itineraries"][0]["price"]["amount"] == 6.0

        # 9. get_trenord_direttrici
        direttrici = await _call_json(session, "get_trenord_direttrici", {"alerts_only": True})
        assert direttrici["source"] == "trenord"
        assert direttrici["count"] == 1
        assert direttrici["direttrici"][0]["code"] == "D001"

        # 10. get_bus_realtime
        bus_rt = await _call_json(session, "get_bus_realtime", {"operator": "brescia", "data_type": "both"})
        assert bus_rt["operator"] == "brescia"
        assert bus_rt["total_matched"]["trip_updates"] == 1
        assert bus_rt["total_matched"]["vehicle_positions"] == 1

        # 11. get_apam_realtime
        apam = await _call_json(session, "get_apam_realtime", {"stop": "Mantova"})
        assert apam["source"] == "apam"
        assert apam["incoming_trips"][0]["route"] == "4C"

        # 12. get_bikemi_stations
        bikemi = await _call_json(session, "get_bikemi_stations", {"query": "Duomo"})
        assert bikemi["source"] == "bikemi"
        assert bikemi["stations"][0]["bikes_available"] == 12

        # 13. get_lombardia_alerts
        alerts = await _call_json(session, "get_lombardia_alerts", {"lang": "it", "limit_per_source": 5})
        assert set(alerts["results"].keys()) == {"atm", "trenord", "autoguidovie", "navigazione_laghi", "muoversi"}
        assert alerts["results"]["atm"]["metro_status"]["M1"] == "Regolare"
        assert alerts["results"]["atm"]["metro_status"]["M3"] == "Rallentamenti"
        assert alerts["errors"] == []

        # 14. gtfs_search
        gtfs_s = await _call_json(session, "gtfs_search", {"feed_id": "atm", "kind": "stops", "query": "Duomo"})
        assert gtfs_s["feed_id"] == "atm"
        assert gtfs_s["count"] >= 1

        # 15. gtfs_stop_ephemeris
        eph = await _call_json(
            session,
            "gtfs_stop_ephemeris",
            {
                "feed_id": "atm",
                "stop": "ST_DUOMO",
                "date": "2026-12-24",
                "start_time": "08:00",
                "end_time": "09:00",
            },
        )
        assert eph["feed_id"] == "atm"
        assert eph["count"] == 1
        assert eph["departures"][0]["route_short_name"] == "M1"
        assert eph["departures"][0]["departure_time"] == "08:15:00"


@pytest.mark.asyncio
async def test_errors_return_structured_json(tmp_path: Path) -> None:
    # BusOne disabled + HTTP 500 on Trenord
    async with _open_session(tmp_path, enable_busone=False, fail_trenord=True) as (session, _http):
        busone_err = await _call_json(session, "get_bus_realtime", {"operator": "brescia"})
        assert "error" in busone_err
        assert busone_err["error"]["source"] == "busone"
        assert "TPL_LOMBARDIA_ENABLE_BUSONE=0" in busone_err["error"]["error"]

        gtfs_busone_err = await _call_json(session, "gtfs_search", {"feed_id": "brescia", "query": "Stazione"})
        assert "error" in gtfs_busone_err
        assert gtfs_busone_err["error"]["source"] == "busone"

        invalid_op = await _call_json(session, "get_bus_realtime", {"operator": "nonexistent_bus"})
        assert "error" in invalid_op
        assert invalid_op["error"]["source"] == "busone"

        http_500 = await _call_json(session, "get_trenord_direttrici", {})
        assert "error" in http_500
        assert http_500["error"]["source"] == "trenord"
        assert http_500["error"]["status_code"] == 500

        bad_board_type = await _call_json(
            session,
            "get_station_board",
            {"station": "S01700", "board_type": "sideways"},
        )
        assert "error" in bad_board_type
        assert bad_board_type["error"]["source"] == "input"

        bad_date = await _call_json(
            session,
            "get_station_board",
            {"station": "S01700", "date": "24-12-2026"},
        )
        assert "error" in bad_date
        assert bad_date["error"]["source"] == "input"

        bad_apam_date = await _call_json(
            session,
            "get_apam_realtime",
            {"stop": "Mantova", "date": "24-12-2026"},
        )
        assert "error" in bad_apam_date
        assert bad_apam_date["error"]["source"] == "input"


def test_parse_rome_datetime_cet_and_cest() -> None:
    assert _parse_rome_datetime(None, None) is None
    assert _parse_rome_datetime("  ", "") is None

    winter = _parse_rome_datetime("2026-12-24", "13:15")
    assert winter is not None
    assert winter.tzinfo == ROME_TZ
    assert winter.isoformat() == "2026-12-24T13:15:00+01:00"

    summer = _parse_rome_datetime("15/07/2026", "09:30:45")
    assert summer is not None
    assert summer.tzinfo == ROME_TZ
    assert summer.isoformat() == "2026-07-15T09:30:45+02:00"

    with pytest.raises(ValueError, match="Invalid date"):
        _parse_rome_datetime("not-a-date", "10:00")
    with pytest.raises(ValueError, match="Invalid time"):
        _parse_rome_datetime("2026-12-24", "25:99")


@pytest.mark.asyncio
async def test_station_board_passes_rome_dst_date_to_viaggiatreno(tmp_path: Path) -> None:
    recorded: list[str] = []
    async with _open_session(tmp_path, recorded_urls=recorded) as (session, _http):
        winter_res = await _call_json(
            session,
            "get_station_board",
            {"station": "S01700", "board_type": "departures", "date": "2026-12-24", "time": "13:15"},
        )
        assert winter_res["queried_at"] == "2026-12-24T13:15:00+01:00"

        summer_res = await _call_json(
            session,
            "get_station_board",
            {"station": "S01700", "board_type": "arrivals", "date": "15/07/2026", "time": "09:30"},
        )
        assert summer_res["queried_at"] == "2026-07-15T09:30:00+02:00"

    decoded = [unquote(u) for u in recorded]
    assert any("Thu Dec 24 2026 13:15:00 GMT+0100" in u for u in decoded)
    assert any("Wed Jul 15 2026 09:30:00 GMT+0200" in u for u in decoded)


@pytest.mark.asyncio
async def test_injected_http_client_not_closed_by_lifespan(tmp_path: Path) -> None:
    cfg = Config(cache_dir=tmp_path / "cache")
    async_client = httpx.AsyncClient(transport=httpx.MockTransport(_build_mock_handler()))
    http = HttpClient(cfg, client=async_client)
    server = create_server(cfg, http_client=http)

    async with create_client_server_memory_streams() as (client_streams, server_streams):
        c_read, c_write = client_streams
        s_read, s_write = server_streams
        server_task = asyncio.create_task(
            server._lowlevel_server.run(
                s_read,
                s_write,
                server._lowlevel_server.create_initialization_options(),
            )
        )
        try:
            async with ClientSession(c_read, c_write) as session:
                await session.initialize()
                res = await _call_json(session, "list_coverage", {"include_cache_status": False})
                assert res["busone_enabled"] is True
        finally:
            server_task.cancel()
            try:
                await server_task
            except asyncio.CancelledError:
                pass

    assert not async_client.is_closed
    await async_client.aclose()
