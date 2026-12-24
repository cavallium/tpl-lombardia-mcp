"""Unit tests for realtime_buses.py (BusOne Lombardia RT, APAM Mantova, BikeMi GBFS)."""

from __future__ import annotations

import asyncio
from datetime import datetime
from pathlib import Path
from typing import Any

import httpx
import pytest

from tpl_lombardia_mcp.config import (
    BUSONE_CLIENT_HEADER,
    BUSONE_USE_HEADER,
    ROME_TZ,
    Config,
)
from tpl_lombardia_mcp.http_client import HttpClient, UpstreamError
from tpl_lombardia_mcp.realtime_buses import RealtimeBusesClient


def _make_config(tmp_path: Path, *, enable_busone: bool = True) -> Config:
    return Config(
        cache_dir=tmp_path / "cache",
        enable_busone=enable_busone,
        http_timeout=5.0,
    )


class TestBusOneRealtime:
    async def test_busone_both_snake_and_camel_case_with_headers_and_filters(
        self, tmp_path: Path
    ) -> None:
        captured_headers: list[dict[str, str]] = []

        # Mix snake_case and camelCase GTFS-RT payloads defensively
        trip_updates_payload: dict[str, Any] = {
            "header": {"gtfs_realtime_version": "2.0", "timestamp": 1735042500},
            "entity": [
                {
                    "id": "tu-1",
                    "trip_update": {
                        "trip": {
                            "trip_id": "TRIP_101",
                            "route_id": "BS_LINEA_1",
                            "direction_id": 0,
                            "start_time": "08:00:00",
                            "start_date": "20261224",
                        },
                        "vehicle": {"id": "BUS-42", "label": "42"},
                        "delay": 180,
                        "timestamp": 1735042490,
                        "stop_time_update": [
                            {
                                "stop_sequence": 3,
                                "stop_id": "STOP_A",
                                "arrival": {"delay": 180, "time": 1735042800},
                                "departure": {"delay": 185, "time": 1735042820},
                            },
                            {
                                "stop_sequence": 4,
                                "stop_id": "STOP_B",
                                "arrival": {"delay": 200, "time": 1735043100},
                            },
                        ],
                    },
                },
                {
                    "id": "tu-2",
                    "tripUpdate": {
                        "trip": {
                            "tripId": "TRIP_202",
                            "routeId": "BS_LINEA_2",
                            "directionId": 1,
                            "startTime": "08:15:00",
                            "startDate": "20261224",
                        },
                        "vehicle": {"id": "BUS-99", "label": "99"},
                        "stopTimeUpdate": [
                            {
                                "stopSequence": 1,
                                "stopId": "STOP_C",
                                "departure": {"delay": 60, "time": 1735043400},
                            }
                        ],
                    },
                },
            ],
        }

        vehicle_positions_payload: dict[str, Any] = {
            "header": {"gtfsRealtimeVersion": "2.0", "timestamp": "1735042501"},
            "entity": [
                {
                    "id": "vp-far",
                    "vehicle": {
                        "trip": {"tripId": "TRIP_202", "routeId": "BS_LINEA_2"},
                        "vehicle": {"id": "BUS-99", "label": "99", "licensePlate": "AB123CD"},
                        "position": {"latitude": 45.6000, "longitude": 10.3000, "bearing": 90.0, "speed": 8.5},
                        "stopId": "STOP_C",
                        "currentStopSequence": 1,
                        "currentStatus": "IN_TRANSIT_TO",
                        "timestamp": 1735042495,
                    },
                },
                {
                    "id": "vp-near",
                    "vehicle": {
                        "trip": {"trip_id": "TRIP_101", "route_id": "BS_LINEA_1"},
                        "vehicle": {"id": "BUS-42", "label": "42"},
                        "position": {"latitude": 45.5416, "longitude": 10.2118, "bearing": 180.0, "speed": 5.0},
                        "stop_id": "STOP_A",
                        "current_stop_sequence": 3,
                        "current_status": "INCOMING_AT",
                        "timestamp": 1735042499,
                    },
                },
            ],
        }

        def handler(request: httpx.Request) -> httpx.Response:
            captured_headers.append(dict(request.headers))
            if str(request.url) == "https://proxy.busone.app/brescia/gtfs-rt/trip-updates.json":
                return httpx.Response(200, json=trip_updates_payload)
            if str(request.url) == "https://proxy.busone.app/brescia/gtfs-rt/vehicle-positions.json":
                return httpx.Response(200, json=vehicle_positions_payload)
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(_make_config(tmp_path), client=raw)
            client = RealtimeBusesClient(http)

            # 1. Both feeds, unfiltered
            res = await client.get_bus_realtime("brescia")
            assert res["operator"] == "brescia"
            assert res["commercial_allowed"] is False
            assert "BusOne" in res["attribution"]
            assert len(res["trip_updates"]) == 2
            assert len(res["vehicle_positions"]) == 2
            assert res["total_matched"] == {"trip_updates": 2, "vehicle_positions": 2}
            assert len(captured_headers) == 2
            for hdrs in captured_headers:
                assert hdrs["x-busone-client"] == BUSONE_CLIENT_HEADER
                assert hdrs["x-busone-use"] == BUSONE_USE_HEADER

            # 2. Filter by route_id (case-insensitive substring)
            res_route = await client.get_bus_realtime("brescia", route_id="linea_1")
            assert [t["trip_id"] for t in res_route["trip_updates"]] == ["TRIP_101"]
            assert [v["trip_id"] for v in res_route["vehicle_positions"]] == ["TRIP_101"]

            # 3. Filter by stop_id
            res_stop = await client.get_bus_realtime("brescia", data_type="trip_updates", stop_id="stop_b")
            assert "vehicle_positions" not in res_stop
            assert [t["trip_id"] for t in res_stop["trip_updates"]] == ["TRIP_101"]
            assert [s["stop_id"] for s in res_stop["trip_updates"][0]["stop_time_updates"]] == ["STOP_B"]

            # 4. Filter by trip_id
            res_trip = await client.get_bus_realtime("brescia", trip_id="TRIP_202")
            assert [t["trip_id"] for t in res_trip["trip_updates"]] == ["TRIP_202"]
            assert [v["trip_id"] for v in res_trip["vehicle_positions"]] == ["TRIP_202"]

            # 5. Vehicle positions proximity filter & distance sorting
            res_near = await client.get_bus_realtime(
                "brescia",
                data_type="vehicle_positions",
                lat=45.5416,
                lon=10.2118,
                radius_km=2.0,
            )
            assert "trip_updates" not in res_near
            assert len(res_near["vehicle_positions"]) == 1
            assert res_near["vehicle_positions"][0]["vehicle_id"] == "BUS-42"
            assert res_near["vehicle_positions"][0]["distance_km"] == pytest.approx(0.0, abs=0.01)

            # 6. Distance sort with wide radius puts nearest first
            res_sorted = await client.get_bus_realtime(
                "brescia",
                data_type="vehicle_positions",
                lat=45.5416,
                lon=10.2118,
                radius_km=50.0,
                limit=1,
            )
            assert res_sorted["total_matched"] == {"vehicle_positions": 2}
            assert len(res_sorted["vehicle_positions"]) == 1
            assert res_sorted["vehicle_positions"][0]["vehicle_id"] == "BUS-42"

    async def test_busone_unknown_operator_and_invalid_data_type(self, tmp_path: Path) -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200))) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))

            with pytest.raises(UpstreamError) as exc_op:
                await client.get_bus_realtime("trenitalia")
            assert exc_op.value.source == "busone"
            assert exc_op.value.hint is not None
            assert "arriva" in exc_op.value.hint
            assert "asf" in exc_op.value.hint

            with pytest.raises(UpstreamError) as exc_dt:
                await client.get_bus_realtime("arriva", data_type="alerts")
            assert exc_dt.value.source == "busone"

            with pytest.raises(UpstreamError):
                await client.get_bus_realtime("arriva", lat=45.5)

    async def test_busone_disabled_raises_structured_error(self, tmp_path: Path) -> None:
        called = False

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal called
            called = True
            return httpx.Response(200, json={})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = RealtimeBusesClient(
                HttpClient(_make_config(tmp_path, enable_busone=False), client=raw)
            )
            with pytest.raises(UpstreamError) as exc_info:
                await client.get_bus_realtime("arriva")
            assert exc_info.value.source == "busone"
            assert "TPL_LOMBARDIA_ENABLE_BUSONE" in exc_info.value.message
            assert called is False

    async def test_busone_partial_failure_on_both(self, tmp_path: Path) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            if "trip-updates.json" in str(request.url):
                return httpx.Response(503)
            return httpx.Response(
                200,
                json={
                    "entity": [
                        {
                            "id": "v1",
                            "vehicle": {
                                "trip": {"trip_id": "T1", "route_id": "R1"},
                                "vehicle": {"id": "V1"},
                                "position": {"latitude": 45.7, "longitude": 9.6},
                            },
                        }
                    ]
                },
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))
            res = await client.get_bus_realtime("arriva", data_type="both")
            assert res["commercial_allowed"] is True
            assert len(res["vehicle_positions"]) == 1
            assert res["trip_updates"] == []
            assert len(res["errors"]) == 1
            assert res["errors"][0]["status_code"] == 503

    async def test_busone_both_endpoints_failing_raises(self, tmp_path: Path) -> None:
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(lambda r: httpx.Response(503))
        ) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))
            with pytest.raises(UpstreamError) as exc_info:
                await client.get_bus_realtime("asf", data_type="both")
            assert exc_info.value.status_code == 503

    async def test_busone_filters_empty_no_data_stop_time_updates_for_compactness(
        self, tmp_path: Path
    ) -> None:
        payload: dict[str, Any] = {
            "header": {"timestamp": 1735042500},
            "entity": [
                {
                    "id": "tu-compact",
                    "trip_update": {
                        "trip": {"trip_id": "TRIP_500", "route_id": "BS_7"},
                        "stop_time_update": [
                            {
                                "stop_sequence": 1,
                                "stop_id": "STOP_EMPTY_1",
                                "schedule_relationship": "NO_DATA",
                            },
                            {
                                "stop_sequence": 2,
                                "stop_id": "STOP_EMPTY_2",
                                "schedule_relationship": "NO_DATA",
                                "arrival": {},
                                "departure": {},
                            },
                            {
                                "stop_sequence": 3,
                                "stop_id": "STOP_REAL",
                                "arrival": {"delay": -93, "time": 1735042900},
                                "schedule_relationship": "SCHEDULED",
                            },
                            {
                                "stop_sequence": 4,
                                "stop_id": "STOP_NO_DATA_WITH_TIME",
                                "arrival": {"time": 1735043000},
                                "schedule_relationship": "NO_DATA",
                            },
                        ],
                    },
                }
            ],
        }

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(lambda r: httpx.Response(200, json=payload))
        ) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))

            res = await client.get_bus_realtime("brescia", data_type="trip_updates", limit=5)
            tu = res["trip_updates"][0]
            assert [s["stop_id"] for s in tu["stop_time_updates"]] == [
                "STOP_REAL",
                "STOP_NO_DATA_WITH_TIME",
            ]
            assert tu["omitted_no_data_stops"] == 2
            assert tu["delay"] == -93

            # Explicitly filtering by a NO_DATA stop_id still returns it
            res_stop = await client.get_bus_realtime(
                "brescia", data_type="trip_updates", stop_id="STOP_EMPTY_1"
            )
            tu_stop = res_stop["trip_updates"][0]
            assert [s["stop_id"] for s in tu_stop["stop_time_updates"]] == ["STOP_EMPTY_1"]
            assert "omitted_no_data_stops" not in tu_stop

    async def test_busone_both_reraises_cancelled_error(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(lambda r: httpx.Response(200, json={}))
        ) as raw:
            http = HttpClient(_make_config(tmp_path), client=raw)
            client = RealtimeBusesClient(http)

            async def fake_get_json(url: str, *args: Any, **kwargs: Any) -> Any:
                if "trip-updates.json" in url:
                    raise asyncio.CancelledError()
                return {"entity": []}

            monkeypatch.setattr(http, "get_json", fake_get_json)

            with pytest.raises(asyncio.CancelledError):
                await client.get_bus_realtime("brescia", data_type="both")


class TestApamRealtime:
    async def test_apam_resolves_name_and_returns_candidates_and_trips(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        fixed_now = datetime(2026, 12, 24, 14, 30, tzinfo=ROME_TZ)
        monkeypatch.setattr("tpl_lombardia_mcp.realtime_buses.rome_now", lambda: fixed_now)

        seen_requests: list[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen_requests.append(request)
            assert request.headers.get("x-requested-with") == "XMLHttpRequest"
            if request.url.path == "/it/autocomplete-stop":
                return httpx.Response(
                    200,
                    json={
                        "results": [
                            {
                                "id": "1001",
                                "code": "MN001",
                                "name": "Mantova FS",
                                "description": "Piazza Don Leoni",
                                "lat": 45.1578,
                                "lng": 10.7825,
                            },
                            {
                                "id": "1002",
                                "code": "MN002",
                                "name": "Mantova Piazza Sordello",
                                "description": "Centro Storico",
                                "lat": 45.1604,
                                "lng": 10.7970,
                            },
                        ]
                    },
                )
            if request.url.path == "/it/mappa/get-incoming-trips":
                assert request.url.params["stopCode"] == "MN001"
                assert request.url.params["date"] == "24/12/2026"
                assert request.url.params["time"] == "14:30"
                return httpx.Response(
                    200,
                    json=[
                        {
                            "tripid": "APAM_T1",
                            "courseId": "C1",
                            "routeId": "R4",
                            "routeShortName": "4C",
                            "routeLongName": "Stazione FS - Centro",
                            "arrivalTime": {"h": 0, "i": 7, "s": 20},
                        },
                        {
                            "tripid": "APAM_T2",
                            "courseId": "C2",
                            "routeId": "R7",
                            "routeShortName": "7E",
                            "routeLongName": "Ospedale - Stazione FS",
                            "arrivalTime": {"h": 1, "i": 5, "s": 0},
                        },
                    ],
                )
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))
            res = await client.get_apam_realtime("Mantova", limit=1)

            assert res["stop"]["code"] == "MN001"
            assert res["stop"]["name"] == "Mantova FS"
            assert res["date"] == "24/12/2026"
            assert res["time"] == "14:30"
            assert len(res["candidate_stops"]) == 2
            assert res["total_matched"] == 2
            assert len(res["incoming_trips"]) == 1
            trip = res["incoming_trips"][0]
            assert trip["route"] == "4C"
            assert trip["route_name"] == "Stazione FS - Centro"
            assert trip["trip_id"] == "APAM_T1"
            assert trip["arrival_time"] == "00:07:20"
            assert "7" in trip["countdown_str"]

    async def test_apam_direct_stop_code_when_autocomplete_empty(self, tmp_path: Path) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/it/autocomplete-stop":
                return httpx.Response(200, json={"results": []})
            if request.url.path == "/it/mappa/get-incoming-trips":
                assert request.url.params["stopCode"] == "MN999"
                assert request.url.params["date"] == "25/12/2026"
                assert request.url.params["time"] == "09:00"
                return httpx.Response(200, json={"trips": []})
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))
            res = await client.get_apam_realtime("MN999", date="25/12/2026", time="09:00")
            assert res["stop"]["code"] == "MN999"
            assert res["incoming_trips"] == []
            assert "candidate_stops" not in res

    async def test_apam_empty_stop_rejected(self, tmp_path: Path) -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200))) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))
            with pytest.raises(UpstreamError):
                await client.get_apam_realtime("   ")

    async def test_apam_date_and_time_normalization_and_validation(self, tmp_path: Path) -> None:
        captured_params: list[dict[str, str]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/it/autocomplete-stop":
                return httpx.Response(200, json={"results": []})
            if request.url.path == "/it/mappa/get-incoming-trips":
                captured_params.append(dict(request.url.params))
                return httpx.Response(200, json=[])
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))

            res_iso = await client.get_apam_realtime("MN001", date="2026-12-24", time="14:30:00")
            assert res_iso["date"] == "24/12/2026"
            assert res_iso["time"] == "14:30"
            assert captured_params[-1]["date"] == "24/12/2026"
            assert captured_params[-1]["time"] == "14:30"

            res_it = await client.get_apam_realtime("MN001", date="24/12/2026", time="09:05")
            assert res_it["date"] == "24/12/2026"
            assert res_it["time"] == "09:05"

            calls_before = len(captured_params)
            for bad_date in ("24-12-2026", "2026-02-30", "not-a-date"):
                with pytest.raises(ValueError, match="Invalid date"):
                    await client.get_apam_realtime("MN001", date=bad_date, time="14:30")
            for bad_time in ("25:00", "14:99", "noon"):
                with pytest.raises(ValueError, match="Invalid time"):
                    await client.get_apam_realtime("MN001", date="2026-12-24", time=bad_time)
            assert len(captured_params) == calls_before

    async def test_apam_live_bucketed_schema_list_coords_and_candidate_dedup(
        self, tmp_path: Path
    ) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/it/autocomplete-stop":
                return httpx.Response(
                    200,
                    json={
                        "results": [
                            {
                                "id": "6721",
                                "code": "000U471",
                                "name": "MANTOVA",
                                "description": "000U471 MANTOVA - Itis",
                                "lat": [45.14208139],
                                "lng": [10.76758222],
                            },
                            {
                                "id": "1937",
                                "code": "000U471",
                                "name": "MANTOVA",
                                "description": "000U471 MANTOVA - Itis",
                                "lat": [45.142081389],
                                "lng": [10.767582222],
                            },
                            {
                                "id": "5223",
                                "code": "000U049",
                                "name": "MANTOVA FS",
                                "description": "000U049 MANTOVA FS",
                                "lat": [45.1583],
                                "lng": [10.7826],
                            },
                        ]
                    },
                )
            if request.url.path == "/it/mappa/get-incoming-trips":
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
                                        "tripid": "035-036-0101-011461",
                                        "courseId": 36,
                                        "routeId": 35,
                                        "routeShortName": "35",
                                        "routeLongName": "Mantova-Ostiglia-Poggio Rusco",
                                        "direction": "Poggio Rusco",
                                        "arrivalTime": {"h": 0, "i": 42, "s": 0},
                                    },
                                    {
                                        "tripid": "015-030-0101-011461",
                                        "courseId": 30,
                                        "routeId": 15,
                                        "routeShortName": "15",
                                        "routeLongName": "Mantova-Roncoferraro-Villimpenta",
                                        "direction": "Villimpenta",
                                        "arrivalTime": {"h": 4, "i": 39, "s": 0},
                                    },
                                ],
                            },
                            {
                                "key": "15_15",
                                "routeShortName": "15",
                                "trips": [
                                    {
                                        "tripid": "015-030-0101-011461",
                                        "courseId": 30,
                                        "routeId": 15,
                                        "routeShortName": "15",
                                        "routeLongName": "Mantova-Roncoferraro-Villimpenta",
                                        "direction": "Villimpenta",
                                        "arrivalTime": {"h": 4, "i": 39, "s": 0},
                                    }
                                ],
                            },
                        ],
                    },
                )
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))
            res = await client.get_apam_realtime("000U049", date="24/12/2026", time="14:00")

            assert res["stop"]["code"] == "000U049"
            assert res["stop"]["lat"] == pytest.approx(45.1583)
            assert res["stop"]["lng"] == pytest.approx(10.7826)
            # Duplicate 000U471 deduplicated while preserving order
            assert [c["code"] for c in res["candidate_stops"]] == ["000U471", "000U049"]
            assert res["candidate_stops"][0]["lat"] == pytest.approx(45.14208139)
            assert res["candidate_stops"][0]["lng"] == pytest.approx(10.76758222)

            assert res["total_matched"] == 2
            assert len(res["incoming_trips"]) == 2
            t0, t1 = res["incoming_trips"]
            assert t0["route"] == "35"
            assert t0["route_name"] == "Mantova-Ostiglia-Poggio Rusco"
            assert t0["direction"] == "Poggio Rusco"
            assert t0["arrival_time"] == "00:42:00"
            assert t0["countdown_str"] == "42 min"
            assert t0["trip_id"] == "035-036-0101-011461"
            assert t1["route"] == "15"
            assert t1["direction"] == "Villimpenta"

    async def test_apam_bucketed_without_0000all_flattens_and_deduplicates(
        self, tmp_path: Path
    ) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/it/autocomplete-stop":
                return httpx.Response(200, json={"results": []})
            if request.url.path == "/it/mappa/get-incoming-trips":
                return httpx.Response(
                    200,
                    json={
                        "results": [
                            {
                                "key": "15",
                                "trips": [
                                    {
                                        "tripid": "T_SHARED",
                                        "routeShortName": "15",
                                        "routeLongName": "Linea 15",
                                        "arrivalTime": {"h": 0, "i": 10, "s": 0},
                                    },
                                    {
                                        "tripid": "T_15_ONLY",
                                        "routeShortName": "15",
                                        "routeLongName": "Linea 15",
                                        "arrivalTime": {"h": 0, "i": 25, "s": 0},
                                    },
                                ],
                            },
                            {
                                "key": "35",
                                "trips": [
                                    {
                                        "tripid": "T_SHARED",
                                        "routeShortName": "15",
                                        "routeLongName": "Linea 15",
                                        "arrivalTime": {"h": 0, "i": 10, "s": 0},
                                    },
                                    {
                                        "courseId": 99,
                                        "routeShortName": "35",
                                        "routeLongName": "Linea 35",
                                        "direction": "Ostiglia",
                                        "arrivalTime": {"h": 0, "i": 30, "s": 0},
                                    },
                                ],
                            },
                        ]
                    },
                )
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))
            res = await client.get_apam_realtime("000U049", date="24/12/2026", time="14:00")
            assert res["total_matched"] == 3
            assert [t["trip_id"] for t in res["incoming_trips"]] == ["T_SHARED", "T_15_ONLY", "99"]
            assert "direction" not in res["incoming_trips"][0]
            assert res["incoming_trips"][2]["direction"] == "Ostiglia"


class TestBikeMiStations:
    async def test_bikemi_join_query_and_proximity(self, tmp_path: Path) -> None:
        info_payload = {
            "last_updated": 1735040000,
            "data": {
                "stations": [
                    {
                        "station_id": "1",
                        "name": "Duomo",
                        "address": "Piazza del Duomo",
                        "lat": 45.4642,
                        "lon": 9.1900,
                    },
                    {
                        "station_id": "2",
                        "name": "Città Studi",
                        "address": "Piazza Leonardo da Vinci",
                        "lat": 45.4781,
                        "lon": 9.2273,
                    },
                    {
                        "station_id": "3",
                        "name": "Cordusio",
                        "address": "Piazza Cordusio",
                        "lat": 45.4654,
                        "lon": 9.1860,
                    },
                ]
            },
        }
        status_payload = {
            "last_updated": 1735042500,
            "data": {
                "stations": [
                    {
                        "station_id": "1",
                        "num_bikes_available": 12,
                        "num_docks_available": 8,
                        "is_renting": True,
                        "is_returning": True,
                    },
                    {
                        "station_id": "2",
                        "num_bikes_available": 4,
                        "num_docks_available": 16,
                        "is_renting": True,
                        "is_returning": False,
                    },
                    {
                        "station_id": "3",
                        "num_bikes_available": 9,
                        "num_docks_available": 11,
                        "is_renting": True,
                        "is_returning": True,
                    },
                ]
            },
        }

        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith("/station_information.json"):
                return httpx.Response(200, json=info_payload)
            if request.url.path.endswith("/station_status.json"):
                return httpx.Response(200, json=status_payload)
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))

            # Accent-folded query
            res_q = await client.get_bikemi_stations(query="citta")
            assert res_q["total_matched"] == 1
            st = res_q["stations"][0]
            assert st["station_id"] == "2"
            assert st["bikes_available"] == 4
            assert st["docks_available"] == 16
            assert st["is_returning"] is False
            assert "distance_km" not in st

            # Proximity search near Duomo (within 1 km -> Duomo & Cordusio, excluding Città Studi)
            res_near = await client.get_bikemi_stations(lat=45.4642, lon=9.1900, radius_km=1.0, limit=5)
            assert [s["station_id"] for s in res_near["stations"]] == ["1", "3"]
            assert res_near["stations"][0]["distance_km"] == pytest.approx(0.0, abs=0.01)
            assert res_near["stations"][1]["distance_km"] > res_near["stations"][0]["distance_km"]

            # Missing lon raises UpstreamError
            with pytest.raises(UpstreamError):
                await client.get_bikemi_stations(lat=45.46)
