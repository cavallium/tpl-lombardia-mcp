"""Integration and unit tests for the tpl-lombardia-mcp server, CLI, and all 15 MCP tools."""

from __future__ import annotations

import asyncio
import contextlib
import io
import json
import zipfile
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import unquote

import httpx
import pytest
from mcp.client.session import ClientSession
from mcp.server.mcpserver import MCPServer
from mcp.shared.memory import create_client_server_memory_streams
from mcp.types import TextContent

import tpl_lombardia_mcp.server as server_mod
from conftest import make_config, open_mock_http
from tpl_lombardia_mcp import __version__
from tpl_lombardia_mcp.config import (
    BUSONE_CLIENT_HEADER,
    BUSONE_DISABLE_NOTE,
    BUSONE_RT_FEEDS,
    BUSONE_USE_HEADER,
    GTFS_FEEDS,
    OPERATOR_COVERAGE,
    Config,
    get_operator_coverage,
)
from tpl_lombardia_mcp.http_client import HttpClient
from tpl_lombardia_mcp.server import AppContext, _get_app_context, create_server, main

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
            "agency_id,agency_name,agency_url,agency_timezone\nATM,ATM Milano,https://www.atm.it,Europe/Rome\n",
        )
        zf.writestr(
            "stops.txt",
            "stop_id,stop_code,stop_name,stop_lat,stop_lon,location_type,parent_station\n"
            "ST_DUOMO,DUO,Duomo M1 M3,45.4642,9.1900,1,\n"
            "ST_DUOMO_1,DUO1,Duomo M1 dir. Rho,45.4643,9.1901,0,ST_DUOMO\n"
            "ST_SESTO,SES,Sesto FS,45.5410,9.2380,0,\n"
            "1001,1001,Cadorna FN M1 M2,45.4682,9.1764,0,\n"
            "10001,10001,Piazza Piola M2,45.4810,9.2260,0,\n",
        )
        zf.writestr(
            "routes.txt",
            "route_id,agency_id,route_short_name,route_long_name,route_type\n"
            "R_M1,ATM,M1,Sesto FS - Rho Fieramilano,1\n"
            "R_90,ATM,90,Circolare Sinistra,3\n",
        )
        zf.writestr(
            "calendar.txt",
            "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n"
            "SVC_ALL,1,1,1,1,1,1,1,20261201,20270131\n",
        )
        zf.writestr(
            "trips.txt",
            "route_id,service_id,trip_id,trip_headsign,direction_id\n"
            "R_M1,SVC_ALL,T_M1_1,Rho Fieramilano,0\n"
            "R_M1,SVC_ALL,T_M1_TERM,Duomo (Capolinea),1\n"
            "R_90,SVC_ALL,T_90_1,Lotto M1 M5,0\n",
        )
        zf.writestr(
            "stop_times.txt",
            "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
            "T_M1_1,08:15:00,08:15:00,ST_DUOMO_1,1\n"
            "T_M1_1,08:30:00,08:30:00,ST_SESTO,2\n"
            "T_M1_TERM,08:05:00,08:05:00,ST_SESTO,1\n"
            "T_M1_TERM,08:25:00,08:25:00,ST_DUOMO_1,2\n"
            "T_90_1,08:20:00,08:20:00,10001,1\n"
            "T_90_1,08:35:00,08:35:00,ST_SESTO,2\n",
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

SAMPLE_ATM_RSS_XML = """<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel><title>ATM Infomobilita</title>
  <item>
    <title>Tram 2 deviato</title>
    <description>&lt;p&gt;Manifestazione in centro&lt;/p&gt;</description>
    <link>https://www.atm.it/it/ViaggiaConNoi/InfoTraffico/Pagine/default.aspx</link>
    <pubDate>Thu, 24 Dec 2026 08:00:00 +0100</pubDate>
  </item>
</channel></rss>
"""

SAMPLE_AUTOGUIDOVIE_RSS_XML = """<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel><title>Autoguidovie Alerts</title>
  <item>
    <title>Deviazione linea Z201</title>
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

        # Verify protocol-required identification headers on BusOne & APAM requests
        if "proxy.busone.app" in url:
            assert request.headers.get("x-busone-client") == BUSONE_CLIENT_HEADER
            assert request.headers.get("x-busone-use") == BUSONE_USE_HEADER
        if "apam.it/" in url:
            assert request.headers.get("x-requested-with") == "XMLHttpRequest"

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
        if url.endswith("/planner/api/searchNearby"):
            return httpx.Response(
                200,
                json={
                    "stops": [
                        {
                            "id": "100",
                            "name": "Milano Duomo",
                            "line": ["M1", "M3"],
                            "transportClass": "2",
                            "x": "9.1900",
                            "y": "45.4642",
                        },
                    ]
                },
            )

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
                        "binarioProgrammatoArrivoDescrizione": "3",
                        "binarioEffettivoArrivoDescrizione": "4",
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
                            "binarioProgrammatoArrivoDescrizione": "3",
                            "binarioEffettivoArrivoDescrizione": "4",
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
                        "nome": "D001",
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
                                "trip": {"trip_id": "9001", "route_id": "42"},
                                "delay": 120,
                                "stop_time_update": [{"stop_id": "501", "arrival": {"delay": 120}}],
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
                                "trip": {"trip_id": "9001", "route_id": "42"},
                                "vehicle": {"id": "BUS42", "label": "42"},
                                "stop_id": "501",
                                "position": {"latitude": 45.5416, "longitude": 10.2118},
                                "timestamp": 1798115000,
                            },
                        }
                    ],
                },
            )

        # APAM Mantova (live list-wrapped lat/lng & route-bucketed incoming trips)
        if "apam.it/it/autocomplete-stop" in url:
            return httpx.Response(
                200,
                json={"results": [{"code": "123", "name": "Mantova FS", "lat": [45.158], "lng": [10.783]}]},
            )
        if "apam.it/it/mappa/get-incoming-trips" in url:
            return httpx.Response(
                200,
                json={
                    "incomingTripsCallRequestId": None,
                    "results": [
                        {
                            "key": "0000all",
                            "routeShortName": "0000all",
                            "trips": [
                                {
                                    "tripid": "APAM_T1",
                                    "courseId": 36,
                                    "routeId": 4,
                                    "routeShortName": "4C",
                                    "routeLongName": "Stazione - Centro",
                                    "direction": "Centro",
                                    "arrivalTime": {"h": 0, "i": 5, "s": 0},
                                }
                            ],
                        }
                    ],
                },
            )

        # BikeMi GBFS v2.3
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
                                "vehicle_types_available": [
                                    {"vehicle_type_id": "bike", "count": 7},
                                    {"vehicle_type_id": "ebike", "count": 5},
                                ],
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
        if "atm.it/it/Pagine/default.aspx" in url or "atm.it/en/Pages/default.aspx" in url:
            return httpx.Response(200, text=SAMPLE_ATM_HTML)
        if "PublishingRSS.aspx" in url:
            return httpx.Response(200, text=SAMPLE_ATM_RSS_XML)
        if "autoguidovie.it/rss" in url:
            return httpx.Response(200, text=SAMPLE_AUTOGUIDOVIE_RSS_XML)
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
        if url.endswith(("gtfs.zip", "google_transit.zip")) or "3z4k-mxz9" in url:
            return httpx.Response(
                200,
                content=SAMPLE_GTFS_ZIP,
                headers={"ETag": '"v1"', "Content-Type": "application/zip"},
            )

        return httpx.Response(404, text=f"Unmocked URL: {url}")

    return handler


@asynccontextmanager
async def _run_mcp_session(server: MCPServer[AppContext]) -> AsyncIterator[ClientSession]:
    """Run an MCP server over in-memory streams and yield an initialized ClientSession."""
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
                yield session
        finally:
            server_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await server_task


@asynccontextmanager
async def _open_session(
    tmp_path: Path,
    *,
    enable_busone: bool = True,
    fail_trenord: bool = False,
    recorded_urls: list[str] | None = None,
) -> AsyncIterator[tuple[ClientSession, HttpClient]]:
    handler = _build_mock_handler(recorded_urls, fail_trenord=fail_trenord)
    async with open_mock_http(handler, tmp_path=tmp_path, enable_busone=enable_busone) as http:
        server = create_server(http.config, http_client=http)
        async with _run_mcp_session(server) as session:
            yield session, http


async def _call_json(session: ClientSession, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    result = await session.call_tool(name, arguments)
    assert not result.is_error, f"Tool {name} returned MCP is_error=True: {result}"
    assert result.content, f"Tool {name} returned empty content"
    block = result.content[0]
    assert isinstance(block, TextContent), f"Expected TextContent from {name}, got {type(block).__name__}"
    parsed = json.loads(block.text)
    assert isinstance(parsed, dict)
    return parsed


async def test_list_tools_exact_15_and_rich_schemas(tmp_path: Path) -> None:
    cfg = make_config(tmp_path)
    server = create_server(cfg)

    direct_tools = await server.list_tools()
    direct_names = {t.name for t in direct_tools}
    assert len(direct_tools) == 15
    assert direct_names == EXPECTED_TOOL_NAMES

    async with _open_session(tmp_path) as (session, _http):
        listed = await session.list_tools()
        assert len(listed.tools) == 15
        by_name = {t.name: t for t in listed.tools}
        assert set(by_name) == EXPECTED_TOOL_NAMES

        for name, tool in by_name.items():
            assert tool.description and tool.description.strip(), f"Tool {name} missing description"
            assert tool.annotations is not None, f"Tool {name} missing ToolAnnotations"
            assert tool.annotations.read_only_hint is True, f"Tool {name} read_only_hint != True"
            assert tool.annotations.destructive_hint is False, f"Tool {name} destructive_hint != False"
            assert tool.annotations.idempotent_hint is True, f"Tool {name} idempotent_hint != True"
            assert tool.annotations.open_world_hint is True, f"Tool {name} open_world_hint != True"
            dumped_ann = tool.annotations.model_dump(by_alias=True)
            assert dumped_ann["readOnlyHint"] is True
            assert dumped_ann["destructiveHint"] is False
            assert dumped_ann["idempotentHint"] is True
            assert dumped_ann["openWorldHint"] is True
            schema = tool.input_schema
            assert isinstance(schema, dict)
            props = schema.get("properties")
            assert isinstance(props, dict) and props, f"Tool {name} missing input_schema properties"
            for param_name, prop in props.items():
                assert prop.get("description"), f"Tool {name}.{param_name} missing parameter description"

        # Verify enum constraints across all 9 enum-constrained tool parameters (7 distinct parameter names)
        assert set(by_name["search_lombardia_stops"].input_schema["properties"]["kind"]["enum"]) == {
            "stops",
            "lines",
            "localities",
            "nearby",
        }
        assert set(by_name["get_station_board"].input_schema["properties"]["board_type"]["enum"]) == {
            "departures",
            "arrivals",
        }
        assert set(by_name["get_bus_realtime"].input_schema["properties"]["operator"]["enum"]) == set(
            BUSONE_RT_FEEDS.keys()
        )
        assert set(by_name["get_bus_realtime"].input_schema["properties"]["data_type"]["enum"]) == {
            "both",
            "trip_updates",
            "vehicle_positions",
        }
        assert set(by_name["get_lombardia_alerts"].input_schema["properties"]["lang"]["enum"]) == {"it", "en"}
        sources_prop = by_name["get_lombardia_alerts"].input_schema["properties"]["sources"]
        array_branches = [b for b in sources_prop.get("anyOf", []) if b.get("type") == "array"]
        assert len(array_branches) == 1
        assert set(array_branches[0]["items"]["enum"]) == {
            "atm",
            "trenord",
            "autoguidovie",
            "navigazione_laghi",
            "muoversi",
        }
        assert set(by_name["gtfs_search"].input_schema["properties"]["feed_id"]["enum"]) == set(GTFS_FEEDS.keys())
        assert set(by_name["gtfs_search"].input_schema["properties"]["kind"]["enum"]) == {"stops", "routes"}
        assert set(by_name["gtfs_stop_ephemeris"].input_schema["properties"]["feed_id"]["enum"]) == set(
            GTFS_FEEDS.keys()
        )

        # Verify radius_km defaults and documented semantics (R5D-3 / R5D-4)
        bus_radius_prop = by_name["get_bus_realtime"].input_schema["properties"]["radius_km"]
        assert bus_radius_prop["default"] is None
        assert "no radius cutoff" in bus_radius_prop["description"]
        assert by_name["get_bikemi_stations"].input_schema["properties"]["radius_km"]["default"] is None
        assert by_name["gtfs_search"].input_schema["properties"]["radius_km"]["default"] is None
        assert "1..20" in by_name["plan_rail_trip"].input_schema["properties"]["adults"]["description"]
        assert "include_arrivals" in by_name["gtfs_stop_ephemeris"].input_schema["properties"]
        assert "busone_rt_feeds" in (by_name["list_coverage"].description or "")


async def test_coverage_and_alerts_tools(tmp_path: Path) -> None:
    async with _open_session(tmp_path) as (session, _http):
        cov = await _call_json(session, "list_coverage", {"include_cache_status": True})
        assert cov["version"] == __version__
        assert cov["busone_enabled"] is True
        assert "only for arriva and italo" in cov["busone_note"]
        assert "personal/non-commercial/NGO only" in cov["busone_note"]
        assert BUSONE_DISABLE_NOTE in cov["busone_note"]
        assert len(cov["gtfs_feeds"]) == 10
        assert len(cov["busone_rt_feeds"]) == 5
        assert all("license" in feed for feed in cov["busone_rt_feeds"])
        assert len(cov["operator_coverage"]) >= 15

        cov_no_cache = await _call_json(session, "list_coverage", {"include_cache_status": False})
        assert len(cov_no_cache["gtfs_feeds"]) == 10
        assert all("cached" not in feed and "enabled" in feed for feed in cov_no_cache["gtfs_feeds"])

        alerts = await _call_json(session, "get_lombardia_alerts", {"lang": "it", "limit_per_source": 5})
        assert set(alerts["results"].keys()) == {"atm", "trenord", "autoguidovie", "navigazione_laghi", "muoversi"}
        assert alerts["results"]["atm"]["metro_status"]["M1"] == "Regolare"
        assert alerts["results"]["atm"]["metro_status"]["M3"] == "Rallentamenti"
        atm_news = alerts["results"]["atm"]["infomobility_news"]
        assert len(atm_news) == 1
        assert atm_news[0]["title"] == "Tram 2 deviato"
        assert "lines" not in atm_news[0]
        assert alerts["results"]["autoguidovie"]["alerts"][0]["lines"] == ["Z201"]
        assert alerts["results"]["trenord"]["direttrici"][0]["code"] == "D001"
        assert alerts["errors"] == []


async def test_muoversi_tools(tmp_path: Path) -> None:
    async with _open_session(tmp_path) as (session, _http):
        trip = await _call_json(
            session,
            "plan_lombardia_trip",
            {"origin": "Milano Duomo", "destination": "Bergamo", "date": "2026-12-24", "time": "14:00"},
        )
        assert trip["source"] == "muoversi"
        assert trip["date"] == "2026-12-24"
        assert trip["count"] == 1

        stops = await _call_json(session, "search_lombardia_stops", {"query": "Duomo", "kind": "stops"})
        assert stops["source"] == "muoversi"
        assert stops["count"] == 2

        tt = await _call_json(
            session,
            "get_lombardia_stop_timetable",
            {"stop": "Milano Duomo", "date": "2026-12-24", "time": "14:00"},
        )
        assert tt["source"] == "muoversi"
        assert tt["date"] == "2026-12-24"
        assert tt["count"] == 1
        assert tt["departures"][0]["line"] == "M1"


async def test_rail_tools(tmp_path: Path) -> None:
    async with _open_session(tmp_path) as (session, _http):
        rail_st = await _call_json(session, "search_rail_stations", {"query": "Cadorna"})
        assert rail_st["count"] == 1
        assert rail_st["total_matched"] == 1
        assert rail_st["stations"][0]["station_id"] == "S01066"

        dep_board = await _call_json(
            session,
            "get_station_board",
            {"station": "S01700", "board_type": "departures", "date": "2026-12-24", "time": "13:15"},
        )
        assert dep_board["station_id"] == "S01700"
        assert dep_board["count"] == 1
        assert dep_board["trains"][0]["train_number"] == "2227"
        assert dep_board["trains"][0]["planned_platform"] == "6"

        arr_board = await _call_json(
            session,
            "get_station_board",
            {"station": "S01700", "board_type": "arrivals", "date": "2026-12-24", "time": "13:15"},
        )
        assert arr_board["trains"][0]["planned_platform"] == "3"
        assert arr_board["trains"][0]["actual_platform"] == "4"

        train = await _call_json(session, "get_train_status", {"train_number": "2227"})
        assert train["train_number"] == "2227"
        assert train["delay_minutes"] == 3
        assert len(train["stops"]) == 1

        rail_trip = await _call_json(
            session,
            "plan_rail_trip",
            {"origin": "Milano Centrale", "destination": "Bergamo", "date": "2026-12-24", "time": "14:00"},
        )
        assert rail_trip["source"] == "lefrecce"
        assert rail_trip["count"] == 1
        assert rail_trip["itineraries"][0]["price"]["amount"] == 6.0

        direttrici = await _call_json(session, "get_trenord_direttrici", {"alerts_only": True})
        assert direttrici["source"] == "trenord"
        assert direttrici["count"] == 1
        assert direttrici["direttrici"][0]["code"] == "D001"


async def test_realtime_bus_apam_and_bikemi_tools(tmp_path: Path) -> None:
    async with _open_session(tmp_path) as (session, _http):
        bus_rt = await _call_json(session, "get_bus_realtime", {"operator": "brescia", "data_type": "both"})
        assert bus_rt["source"] == "busone"
        assert bus_rt["operator"] == "brescia"
        assert bus_rt["count"] == {"trip_updates": 1, "vehicle_positions": 1}
        assert bus_rt["total_matched"] == {"trip_updates": 1, "vehicle_positions": 1}

        apam = await _call_json(
            session,
            "get_apam_realtime",
            {"stop": "Mantova", "date": "2026-12-24", "time": "14:00"},
        )
        assert apam["source"] == "apam"
        assert apam["date"] == "2026-12-24"
        assert apam["count"] == 1
        assert apam["total_matched"] == 1
        assert apam["stop"]["code"] == "123"
        assert apam["stop"]["lat"] == pytest.approx(45.158)
        assert apam["stop"]["lon"] == pytest.approx(10.783)
        assert "lng" not in apam["stop"]
        first_trip = apam["incoming_trips"][0]
        assert first_trip["route"] == "4C"
        assert first_trip["direction"] == "Centro"
        assert first_trip["wait_duration"] == "00:05:00"
        assert first_trip["countdown_str"] == "5 min"
        assert first_trip["estimated_arrival_time"] == "14:05"
        assert first_trip["estimated_arrival_datetime"] == "2026-12-24T14:05+01:00"

        bikemi = await _call_json(session, "get_bikemi_stations", {"query": "Duomo"})
        assert bikemi["source"] == "bikemi"
        assert bikemi["count"] == 1
        assert bikemi["total_matched"] == 1
        assert bikemi["stations"][0]["bikes_available"] == 12
        assert bikemi["stations"][0]["vehicle_types_available"] == [
            {"vehicle_type_id": "bike", "count": 7},
            {"vehicle_type_id": "ebike", "count": 5},
        ]


async def test_gtfs_tools(tmp_path: Path) -> None:
    async with _open_session(tmp_path) as (session, _http):
        gtfs_s = await _call_json(session, "gtfs_search", {"feed_id": "atm", "kind": "stops", "query": "Duomo"})
        assert gtfs_s["source"] == "gtfs"
        assert gtfs_s["feed_id"] == "atm"
        assert gtfs_s["count"] >= 1
        assert gtfs_s["total_matched"] >= 1
        assert gtfs_s["min_date"] == "2026-12-01"
        assert gtfs_s["max_date"] == "2027-01-31"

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
        assert eph["source"] == "gtfs"
        assert eph["feed_id"] == "atm"
        assert eph["date"] == "2026-12-24"
        assert eph["count"] == 1
        assert eph["total_matched"] == 1
        assert eph["departures"][0]["route_short_name"] == "M1"
        assert eph["departures"][0]["departure_time"] == "08:15:00"

        eph_with_arrivals = await _call_json(
            session,
            "gtfs_stop_ephemeris",
            {
                "feed_id": "atm",
                "stop": "ST_DUOMO",
                "date": "2026-12-24",
                "start_time": "08:00",
                "end_time": "09:00",
                "include_arrivals": True,
            },
        )
        assert eph_with_arrivals["count"] == 2
        assert [d["departure_time"] for d in eph_with_arrivals["departures"]] == ["08:15:00", "08:25:00"]


@pytest.mark.parametrize(
    ("tool_name", "arguments", "expected_source", "expected_status", "expected_substr"),
    [
        ("get_bus_realtime", {"operator": "brescia"}, "busone", None, "TPL_LOMBARDIA_ENABLE_BUSONE=0"),
        ("gtfs_search", {"feed_id": "brescia", "query": "Stazione"}, "busone", None, "TPL_LOMBARDIA_ENABLE_BUSONE=0"),
        ("get_trenord_direttrici", {}, "trenord", 500, None),
    ],
)
async def test_upstream_errors_return_uniform_structured_json(
    tmp_path: Path,
    tool_name: str,
    arguments: dict[str, Any],
    expected_source: str,
    expected_status: int | None,
    expected_substr: str | None,
) -> None:
    async with _open_session(tmp_path, enable_busone=False, fail_trenord=True) as (session, _http):
        res = await _call_json(session, tool_name, arguments)
        err = res["error"]
        assert err["source"] == expected_source
        assert isinstance(err["error"], str) and err["error"]
        if expected_status is not None:
            assert err["status_code"] == expected_status
        if expected_substr is not None:
            assert expected_substr in err["error"]


@pytest.mark.parametrize(
    ("tool_name", "arguments", "expected_substr"),
    [
        ("get_station_board", {"station": "S01700", "date": "24-12-2026"}, "Invalid date"),
        ("get_apam_realtime", {"stop": "Mantova", "date": "24-12-2026"}, "Invalid date"),
        ("plan_lombardia_trip", {"origin": "Milano Duomo", "destination": "Bergamo", "modes": ["spaceship"]}, "mode"),
        ("get_bikemi_stations", {"query": "Duomo", "radius_km": 0.5}, "radius_km"),
        ("gtfs_search", {"feed_id": "atm", "kind": "routes", "lat": 45.4, "lon": 9.1}, "kind='stops'"),
        ("gtfs_search", {"feed_id": "atm", "kind": "stops", "query": "Duomo", "radius_km": 0.5}, "radius_km"),
        ("search_lombardia_stops", {"kind": "stops", "query": "Duomo", "modes": ["bus"]}, "nearby"),
        ("search_lombardia_stops", {"kind": "stops", "query": "Duomo", "lat": 45.4642, "lon": 9.19}, "nearby"),
        ("search_rail_stations", {"query": "   "}, "empty"),
        ("plan_rail_trip", {"origin": "Milano", "destination": "Bergamo", "adults": 25}, "adults"),
    ],
)
async def test_input_validation_errors_return_uniform_structured_json(
    tmp_path: Path,
    tool_name: str,
    arguments: dict[str, Any],
    expected_substr: str,
) -> None:
    async with _open_session(tmp_path) as (session, _http):
        res = await _call_json(session, tool_name, arguments)
        err = res["error"]
        assert err["source"] == "input"
        assert "message" not in err
        assert expected_substr in err["error"]


@pytest.mark.parametrize(
    ("tool_name", "arguments"),
    [
        ("get_bus_realtime", {"operator": "nonexistent_bus"}),
        ("get_station_board", {"station": "S01700", "board_type": "sideways"}),
        ("get_lombardia_alerts", {"sources": ["unknown_source"]}),
    ],
)
async def test_enum_constraints_enforced_at_mcp_schema_boundary(
    tmp_path: Path,
    tool_name: str,
    arguments: dict[str, Any],
) -> None:
    async with _open_session(tmp_path) as (session, _http):
        res = await session.call_tool(tool_name, arguments)
        assert res.is_error is True


async def test_list_coverage_busone_disabled_metadata(tmp_path: Path) -> None:
    async with _open_session(tmp_path, enable_busone=False) as (session, _http):
        cov = await _call_json(session, "list_coverage", {"include_cache_status": False})
        assert cov["busone_enabled"] is False
        assert "only for arriva and italo" in cov["busone_note"]
        assert "personal/non-commercial/NGO only" in cov["busone_note"]
        assert BUSONE_DISABLE_NOTE in cov["busone_note"]
        busone_feeds = [f for f in cov["gtfs_feeds"] if f["requires_busone"]]
        assert busone_feeds and all(f["enabled"] is False for f in busone_feeds)
        assert all(f["enabled"] is False for f in cov["busone_rt_feeds"])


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


async def test_injected_http_client_not_closed_by_lifespan(tmp_path: Path) -> None:
    cfg = make_config(tmp_path)
    async_client = httpx.AsyncClient(transport=httpx.MockTransport(_build_mock_handler()))
    http = HttpClient(cfg, client=async_client)
    server = create_server(cfg, http_client=http)

    try:
        async with _run_mcp_session(server) as session:
            res = await _call_json(session, "list_coverage", {"include_cache_status": False})
            assert res["busone_enabled"] is True

        assert not async_client.is_closed
    finally:
        await http.aclose()
        await async_client.aclose()


async def test_create_server_rejects_mismatched_config_and_http_client(tmp_path: Path) -> None:
    cfg_a = make_config(tmp_path, cache_dir=tmp_path / "cache_a", enable_busone=True)
    cfg_b = make_config(tmp_path, cache_dir=tmp_path / "cache_b", enable_busone=False)
    http = HttpClient(cfg_a)
    try:
        with pytest.raises(ValueError, match=r"does not match http_client\.config"):
            create_server(cfg_b, http_client=http)

        # Matching config or omitted config succeeds
        assert create_server(cfg_a, http_client=http) is not None
        assert create_server(http_client=http) is not None
    finally:
        await http.aclose()


async def test_owned_http_client_closes_on_lifespan_exit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    created: list[HttpClient] = []
    real_http_client = HttpClient

    def tracking_http_client(cfg: Config) -> HttpClient:
        instance = real_http_client(cfg)
        created.append(instance)
        return instance

    monkeypatch.setattr(server_mod, "HttpClient", tracking_http_client)
    cfg = make_config(tmp_path)
    server = create_server(cfg)

    async with _run_mcp_session(server) as session:
        assert len(created) == 1
        assert created[0]._client is not None
        assert not created[0]._client.is_closed
        res = await _call_json(session, "list_coverage", {"include_cache_status": False})
        assert res["busone_enabled"] is True

    assert len(created) == 1
    assert created[0]._client.is_closed


async def test_list_coverage_returns_copy_without_mutating_operator_coverage(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original_first = dict(OPERATOR_COVERAGE[0])
    captured: list[list[dict[str, Any]]] = []
    real_get_operator_coverage = get_operator_coverage

    def spying_get_operator_coverage() -> list[dict[str, Any]]:
        copied = real_get_operator_coverage()
        captured.append(copied)
        return copied

    monkeypatch.setattr(server_mod, "get_operator_coverage", spying_get_operator_coverage)

    async with _open_session(tmp_path) as (session, _http):
        cov = await _call_json(session, "list_coverage", {"include_cache_status": False})
        assert len(captured) == 1
        assert captured[0] is not OPERATOR_COVERAGE
        assert captured[0][0] is not OPERATOR_COVERAGE[0]

        captured[0][0]["operator"] = "MUTATED_IN_MEMORY"
        cov["operator_coverage"][0]["operator"] = "MUTATED_JSON"

    assert OPERATOR_COVERAGE[0] == original_first


async def test_get_train_status_accepts_integer_train_number(tmp_path: Path) -> None:
    async with _open_session(tmp_path) as (session, _http):
        train = await _call_json(session, "get_train_status", {"train_number": 2227})
        assert train["train_number"] == "2227"
        assert train["delay_minutes"] == 3
        assert len(train["stops"]) == 1

        bad_train = await _call_json(session, "get_train_status", {"train_number": -5})
        assert bad_train["error"]["source"] == "input"
        assert "positive" in bad_train["error"]["error"]


async def test_list_coverage_tolerates_corrupted_sqlite_file(tmp_path: Path) -> None:
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir(parents=True, exist_ok=True)
    (cache_dir / "atm.sqlite").write_bytes(b"corrupted-not-a-valid-sqlite-header")

    async with _open_session(tmp_path) as (session, _http):
        cov = await _call_json(session, "list_coverage", {"include_cache_status": True})
        assert "error" not in cov
        assert len(cov["gtfs_feeds"]) == 10
        atm_feed = next(f for f in cov["gtfs_feeds"] if f["feed_id"] == "atm")
        assert atm_feed["cached"] is False
        assert atm_feed["stops_count"] is None


async def test_widened_integer_inputs_accepted_end_to_end(tmp_path: Path) -> None:
    async with _open_session(tmp_path) as (session, _http):
        trip = await _call_json(
            session,
            "plan_lombardia_trip",
            {
                "origin": "Milano Duomo",
                "destination": "Bergamo",
                "date": "2026-12-24",
                "time": "14:00",
                "modes": [1, 2],
            },
        )
        assert trip["source"] == "muoversi"
        assert trip["count"] == 1

        nearby = await _call_json(
            session,
            "search_lombardia_stops",
            {"kind": "nearby", "lat": 45.4642, "lon": 9.19, "modes": [1, 2]},
        )
        assert nearby["source"] == "muoversi"
        assert nearby["count"] == 1
        assert nearby["results"][0]["id"] == "100"
        assert nearby["results"][0]["name"] == "Milano Duomo"
        assert nearby["results"][0]["lines"] == ["M1", "M3"]
        assert nearby["results"][0]["transport"] == "metro"

        tt = await _call_json(
            session,
            "get_lombardia_stop_timetable",
            {"stop": "Milano Duomo", "date": "2026-12-24", "time": "14:00", "modes": [1, 2]},
        )
        assert tt["source"] == "muoversi"
        assert tt["count"] == 1

        rail_trip = await _call_json(
            session,
            "plan_rail_trip",
            {
                "origin": 830001700,
                "destination": 830001529,
                "date": "2026-12-24",
                "time": "14:00",
            },
        )
        assert rail_trip["source"] == "lefrecce"
        assert rail_trip["count"] == 1

        bus_rt = await _call_json(
            session,
            "get_bus_realtime",
            {"operator": "brescia", "route_id": 42, "stop_id": 501, "trip_id": 9001},
        )
        assert bus_rt["source"] == "busone"
        assert bus_rt["count"] == {"trip_updates": 1, "vehicle_positions": 1}

        apam = await _call_json(
            session,
            "get_apam_realtime",
            {"stop": 123, "date": "2026-12-24", "time": "14:00"},
        )
        assert apam["source"] == "apam"
        assert apam["stop"]["code"] == "123"
        assert apam["count"] == 1

        bikemi = await _call_json(session, "get_bikemi_stations", {"query": 1})
        assert bikemi["source"] == "bikemi"
        assert bikemi["count"] == 1
        assert bikemi["stations"][0]["station_id"] == "1"

        gtfs_s = await _call_json(session, "gtfs_search", {"feed_id": "atm", "kind": "stops", "query": 1001})
        assert gtfs_s["source"] == "gtfs"
        assert gtfs_s["count"] == 1
        assert gtfs_s["results"][0]["stop_id"] == "1001"

        eph = await _call_json(
            session,
            "gtfs_stop_ephemeris",
            {
                "feed_id": "atm",
                "stop": 10001,
                "route_short_name": 90,
                "date": "2026-12-24",
                "start_time": "08:00",
                "end_time": "09:00",
            },
        )
        assert eph["feed_id"] == "atm"
        assert eph["count"] == 1
        assert eph["departures"][0]["route_short_name"] == "90"
        assert eph["departures"][0]["departure_time"] == "08:20:00"


def test_cli_help_version_and_default_stdio(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as help_exc:
        main(["--help"])
    assert help_exc.value.code == 0
    help_out = capsys.readouterr().out
    assert "tpl-lombardia-mcp" in help_out
    assert "--version" in help_out

    with pytest.raises(SystemExit) as ver_exc:
        main(["--version"])
    assert ver_exc.value.code == 0
    ver_out = capsys.readouterr().out.strip()
    assert ver_out == f"tpl-lombardia-mcp {__version__}"

    ran_transports: list[str] = []

    class _DummyServer:
        def run(self, *, transport: str) -> None:
            ran_transports.append(transport)

    monkeypatch.setattr(server_mod, "create_server", lambda: _DummyServer())
    main([])
    assert ran_transports == ["stdio"]


def test_get_app_context_raises_when_uninitialized() -> None:
    fake_ctx: Any = SimpleNamespace(request_context=SimpleNamespace(lifespan_context=None))
    with pytest.raises(RuntimeError, match="Application context is not initialized"):
        _get_app_context(fake_ctx)
