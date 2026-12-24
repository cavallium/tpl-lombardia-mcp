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
from tpl_lombardia_mcp.realtime_buses import (
    MAX_STOP_UPDATES_PER_TRIP,
    MAX_STOP_UPDATES_SINGLE_TRIP,
    RealtimeBusesClient,
)


def _make_config(tmp_path: Path, *, enable_busone: bool = True) -> Config:
    return Config(
        cache_dir=tmp_path / "cache",
        enable_busone=enable_busone,
        http_timeout=5.0,
    )


class TestBusOneRealtime:
    async def test_busone_both_snake_and_camel_case_with_headers_and_filters(self, tmp_path: Path) -> None:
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
                        "position": {
                            "latitude": 45.6000,
                            "longitude": 10.3000,
                            "bearing": 90.0,
                            "speed": 8.5,
                        },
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
                        "position": {
                            "latitude": 45.5416,
                            "longitude": 10.2118,
                            "bearing": 180.0,
                            "speed": 5.0,
                        },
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

            # 1. Both feeds, unfiltered — feed_timestamps coerced to int
            res = await client.get_bus_realtime("brescia")
            assert res["source"] == "busone"
            assert res["operator"] == "brescia"
            assert res["commercial_allowed"] is False
            assert "BusOne" in res["attribution"]
            assert len(res["trip_updates"]) == 2
            assert len(res["vehicle_positions"]) == 2
            assert res["count"] == {"trip_updates": 2, "vehicle_positions": 2}
            assert res["total_matched"] == {"trip_updates": 2, "vehicle_positions": 2}
            assert res["errors"] == []
            assert res["feed_timestamps"] == {
                "trip_updates": 1735042500,
                "vehicle_positions": 1735042501,
            }
            assert isinstance(res["feed_timestamps"]["vehicle_positions"], int)
            assert "note" not in res
            assert len(captured_headers) == 2
            for hdrs in captured_headers:
                assert hdrs["x-busone-client"] == BUSONE_CLIENT_HEADER
                assert hdrs["x-busone-use"] == BUSONE_USE_HEADER

            # 2. Filter by route_id (case-insensitive substring)
            res_route = await client.get_bus_realtime("brescia", route_id="linea_1")
            assert [t["trip_id"] for t in res_route["trip_updates"]] == ["TRIP_101"]
            assert [v["trip_id"] for v in res_route["vehicle_positions"]] == ["TRIP_101"]
            assert res_route["count"] == {"trip_updates": 1, "vehicle_positions": 1}

            # 3. Filter by stop_id
            res_stop = await client.get_bus_realtime("brescia", data_type="trip_updates", stop_id="stop_b")
            assert "vehicle_positions" not in res_stop
            assert res_stop["count"] == {"trip_updates": 1}
            assert res_stop["errors"] == []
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
            assert "note" not in res_near
            assert res_near["count"] == {"vehicle_positions": 1}
            assert res_near["errors"] == []
            assert len(res_near["vehicle_positions"]) == 1
            assert res_near["vehicle_positions"][0]["vehicle_id"] == "BUS-42"
            assert res_near["vehicle_positions"][0]["distance_km"] == pytest.approx(0.0, abs=0.01)

            # 6. Proximity filter with data_type="both" attaches clarifying note
            res_both_near = await client.get_bus_realtime(
                "brescia",
                data_type="both",
                lat=45.5416,
                lon=10.2118,
                radius_km=2.0,
            )
            assert res_both_near["note"] == ("Proximity filter (lat/lon/radius_km) applies to vehicle_positions only.")
            assert res_both_near["count"] == {"trip_updates": 2, "vehicle_positions": 1}
            assert len(res_both_near["vehicle_positions"]) == 1
            assert len(res_both_near["trip_updates"]) == 2

            # 7. Distance sort with wide radius puts nearest first
            res_sorted = await client.get_bus_realtime(
                "brescia",
                data_type="vehicle_positions",
                lat=45.5416,
                lon=10.2118,
                radius_km=50.0,
                limit=1,
            )
            assert res_sorted["count"] == {"vehicle_positions": 1}
            assert res_sorted["total_matched"] == {"vehicle_positions": 2}
            assert len(res_sorted["vehicle_positions"]) == 1
            assert res_sorted["vehicle_positions"][0]["vehicle_id"] == "BUS-42"

    async def test_busone_proximity_without_radius_sorts_all_vehicles_nearest_first(self, tmp_path: Path) -> None:
        vehicle_positions_payload: dict[str, Any] = {
            "header": {"timestamp": 1735042501},
            "entity": [
                {
                    "id": "vp-far",
                    "vehicle": {
                        "trip": {"trip_id": "TRIP_202", "route_id": "BS_LINEA_2"},
                        "vehicle": {"id": "BUS-99", "label": "99"},
                        "position": {"latitude": 45.6000, "longitude": 10.3000},
                    },
                },
                {
                    "id": "vp-near",
                    "vehicle": {
                        "trip": {"trip_id": "TRIP_101", "route_id": "BS_LINEA_1"},
                        "vehicle": {"id": "BUS-42", "label": "42"},
                        "position": {"latitude": 45.5416, "longitude": 10.2118},
                    },
                },
            ],
        }

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(lambda r: httpx.Response(200, json=vehicle_positions_payload))
        ) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))
            res = await client.get_bus_realtime(
                "brescia",
                data_type="vehicle_positions",
                lat=45.5416,
                lon=10.2118,
            )
            assert res["source"] == "busone"
            assert res["count"] == {"vehicle_positions": 2}
            assert res["total_matched"] == {"vehicle_positions": 2}
            assert res["errors"] == []
            assert [v["vehicle_id"] for v in res["vehicle_positions"]] == ["BUS-42", "BUS-99"]
            assert res["vehicle_positions"][0]["distance_km"] == pytest.approx(0.0, abs=0.01)
            assert res["vehicle_positions"][1]["distance_km"] == pytest.approx(9.45, abs=0.2)
            assert res["vehicle_positions"][1]["distance_km"] > 1.0

    @pytest.mark.parametrize(
        ("operator", "kwargs", "match"),
        [
            ("trenitalia", {}, r"Unknown BusOne Lombardia bus operator.*arriva.*asf"),
            ("arriva", {"data_type": "alerts"}, "Invalid data_type"),
            ("arriva", {"lat": 45.5}, "provided together"),
            ("arriva", {"lon": 9.5}, "provided together"),
            ("arriva", {"lat": float("nan"), "lon": 9.5}, "finite"),
            ("arriva", {"lat": 45.5, "lon": float("inf")}, "finite"),
            ("arriva", {"lat": 95.0, "lon": 9.5}, "lat must be between -90 and 90"),
            ("arriva", {"lat": 45.5, "lon": -185.0}, "lon must be between -180 and 180"),
            ("arriva", {"radius_km": 5.0}, "radius_km requires both lat and lon"),
            ("arriva", {"lat": 45.5, "lon": 9.5, "radius_km": float("nan")}, "finite"),
            ("arriva", {"lat": 45.5, "lon": 9.5, "radius_km": float("inf")}, "finite"),
            ("arriva", {"lat": 45.5, "lon": 9.5, "radius_km": 0.0}, "> 0"),
            ("arriva", {"lat": 45.5, "lon": 9.5, "radius_km": -2.0}, "> 0"),
            ("arriva", {"lat": 45.5, "lon": 9.5, "radius_km": 600.0}, r"<= 500\.0"),
            ("arriva", {"limit": True}, "boolean"),
        ],
    )
    async def test_busone_input_validation_raises_value_error(
        self,
        tmp_path: Path,
        operator: str,
        kwargs: dict[str, Any],
        match: str,
    ) -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200))) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))
            with pytest.raises(ValueError, match=match):
                await client.get_bus_realtime(operator, **kwargs)

    async def test_busone_disabled_raises_structured_error(self, tmp_path: Path) -> None:
        called = False

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal called
            called = True
            return httpx.Response(200, json={})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path, enable_busone=False), client=raw))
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

    async def test_busone_both_endpoints_failing_includes_both_messages(self, tmp_path: Path) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            if "trip-updates.json" in str(request.url):
                return httpx.Response(503)
            return httpx.Response(502)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))
            with pytest.raises(UpstreamError) as exc_info:
                await client.get_bus_realtime("asf", data_type="both")
            assert exc_info.value.status_code == 503
            assert "503" in exc_info.value.message
            assert "502" in exc_info.value.message
            assert "trip_updates" in exc_info.value.message
            assert "vehicle_positions" in exc_info.value.message

    async def test_busone_no_data_enum_empty_trips_delay_scan_and_stop_truncation(self, tmp_path: Path) -> None:
        many_stus = [
            {
                "stop_sequence": i,
                "stop_id": f"STOP_{i}",
                "arrival": {"time": 1735042800 + i * 60} if i < 12 else {"delay": 75, "time": 1735042800 + i * 60},
                "schedule_relationship": "SCHEDULED",
            }
            for i in range(1, 16)
        ]
        payload: dict[str, Any] = {
            "header": {"timestamp": "1735042500"},
            "entity": [
                {
                    # Only NO_DATA (string or numeric enum 2) and no trip delay -> skipped unless filtered
                    "id": "tu-empty-only",
                    "trip_update": {
                        "trip": {"trip_id": "", "tripId": "TRIP_EMPTY", "route_id": "", "routeId": "BS_9"},
                        "stop_time_update": [
                            {"stop_sequence": 1, "stop_id": "S1", "schedule_relationship": "NO_DATA"},
                            {"stop_sequence": 2, "stop_id": "S2", "schedule_relationship": 2},
                        ],
                    },
                },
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
                                "schedule_relationship": 2,
                                "arrival": {},
                                "departure": {},
                            },
                            {
                                "stop_sequence": 3,
                                "stop_id": "STOP_TIME_ONLY",
                                "arrival": {"time": 1735042850},
                                "schedule_relationship": "SCHEDULED",
                            },
                            {
                                "stop_sequence": 4,
                                "stop_id": "STOP_REAL",
                                "arrival": {"delay": -93, "time": 1735042900},
                                "schedule_relationship": "SCHEDULED",
                            },
                            {
                                "stop_sequence": 5,
                                "stop_id": "STOP_NO_DATA_WITH_TIME",
                                "arrival": {"time": 1735043000},
                                "schedule_relationship": 2,
                            },
                        ],
                    },
                },
                {
                    "id": "tu-many",
                    "trip_update": {
                        "trip": {"trip_id": "TRIP_MANY", "route_id": "BS_10"},
                        "stop_time_update": many_stus,
                    },
                },
            ],
        }

        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200, json=payload))) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))

            res = await client.get_bus_realtime("brescia", data_type="trip_updates", limit=5)
            # Empty NO_DATA-only trip skipped automatically
            assert [t["trip_id"] for t in res["trip_updates"]] == ["TRIP_500", "TRIP_MANY"]
            assert res["feed_timestamps"]["trip_updates"] == 1735042500

            tu = res["trip_updates"][0]
            assert [s["stop_id"] for s in tu["stop_time_updates"]] == [
                "STOP_TIME_ONLY",
                "STOP_REAL",
                "STOP_NO_DATA_WITH_TIME",
            ]
            assert tu["omitted_no_data_stops"] == 2
            # Scanned past STOP_TIME_ONLY (delay=None) to find -93 on STOP_REAL
            assert tu["delay"] == -93
            assert "truncated_stop_updates" not in tu

            # Trip with 15 stop_time_updates is capped to MAX_STOP_UPDATES_PER_TRIP=10,
            # while still scanning all 15 to find delay=75 on stop #12!
            tu_many = res["trip_updates"][1]
            assert len(tu_many["stop_time_updates"]) == MAX_STOP_UPDATES_PER_TRIP
            assert tu_many["truncated_stop_updates"] == 5
            assert tu_many["delay"] == 75

            # Explicitly filtering by trip_id returns empty NO_DATA trip + exercises empty-string fallback
            res_empty_trip = await client.get_bus_realtime("brescia", data_type="trip_updates", trip_id="TRIP_EMPTY")
            assert len(res_empty_trip["trip_updates"]) == 1
            empty_tu = res_empty_trip["trip_updates"][0]
            assert empty_tu["trip_id"] == "TRIP_EMPTY"
            assert empty_tu["route_id"] == "BS_9"
            assert empty_tu["omitted_no_data_stops"] == 2
            assert empty_tu["stop_time_updates"] == []

            # Explicitly filtering by a NO_DATA stop_id still returns it
            res_stop = await client.get_bus_realtime("brescia", data_type="trip_updates", stop_id="STOP_EMPTY_1")
            tu_stop = res_stop["trip_updates"][0]
            assert [s["stop_id"] for s in tu_stop["stop_time_updates"]] == ["STOP_EMPTY_1"]
            assert "omitted_no_data_stops" not in tu_stop

    async def test_busone_zero_coords_unrounded_distance_and_limit_cap(self, tmp_path: Path) -> None:
        # 1 degree latitude ~= 111.195 km.
        # At lat=0.0, lon=0.0:
        #   lat=0.000001 -> ~0.00011 km (rounds to 0.000)
        #   lat=0.000004 -> ~0.00044 km (rounds to 0.000)
        #   lat=0.008997 -> ~1.00042 km (rounds to 1.000, MUST be excluded for radius_km=1.0!)
        entities: list[dict[str, Any]] = [
            {
                "id": "vp-outside-boundary",
                "vehicle": {
                    "trip": {"trip_id": "T_OUT", "route_id": "R1"},
                    "vehicle": {"id": "V_OUT"},
                    "position": {"latitude": 0.008997, "longitude": 0.0},
                },
            },
            {
                "id": "vp-farther-tie",
                "vehicle": {
                    "trip": {"trip_id": "T_FAR", "route_id": "R1"},
                    "vehicle": {"id": "V_FAR"},
                    "position": {"latitude": 0.000004, "longitude": 0.0},
                },
            },
            {
                "id": "vp-nearer-tie",
                "vehicle": {
                    "trip": {"trip_id": "T_NEAR", "route_id": "R1"},
                    "vehicle": {"id": "V_NEAR"},
                    "position": {"latitude": 0.000001, "longitude": 0.0},
                },
            },
        ]
        # Add 120 more vehicles far away to verify limit upper cap at 100
        entities.extend(
            {
                "id": f"vp-extra-{i}",
                "vehicle": {
                    "trip": {"trip_id": f"T_EX_{i}", "route_id": "R2"},
                    "vehicle": {"id": f"V_EX_{i}"},
                    "position": {"latitude": 1.0 + i * 0.001, "longitude": 0.0},
                },
            }
            for i in range(120)
        )

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(lambda r: httpx.Response(200, json={"entity": entities}))
        ) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))

            res_zero = await client.get_bus_realtime(
                "brescia",
                data_type="vehicle_positions",
                lat=0.0,
                lon=0.0,
                radius_km=1.0,
            )
            # V_OUT at ~1.00042 km excluded; V_NEAR sorted strictly before V_FAR despite both rounding to 0.0
            assert [v["vehicle_id"] for v in res_zero["vehicle_positions"]] == ["V_NEAR", "V_FAR"]
            assert res_zero["vehicle_positions"][0]["distance_km"] == 0.0
            assert res_zero["vehicle_positions"][1]["distance_km"] == 0.0

            # Limit upper cap at 100
            res_cap = await client.get_bus_realtime("brescia", data_type="vehicle_positions", limit=500)
            assert res_cap["limit"] == 100
            assert len(res_cap["vehicle_positions"]) == 100
            assert res_cap["total_matched"]["vehicle_positions"] == 123

    async def test_busone_both_reraises_cancelled_error(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200, json={}))) as raw:
            http = HttpClient(_make_config(tmp_path), client=raw)
            client = RealtimeBusesClient(http)

            async def fake_get_json(url: str, *args: Any, **kwargs: Any) -> Any:
                if "trip-updates.json" in url:
                    raise asyncio.CancelledError()
                return {"entity": []}

            monkeypatch.setattr(http, "get_json", fake_get_json)

            with pytest.raises(asyncio.CancelledError):
                await client.get_bus_realtime("brescia", data_type="both")

    async def test_busone_trip_updates_preserves_non_scheduled_empty_trips(self, tmp_path: Path) -> None:
        payload: dict[str, Any] = {
            "header": {"timestamp": 1735042500},
            "entity": [
                {
                    "id": "tu-sched-str",
                    "trip_update": {
                        "trip": {"trip_id": "T_SCHED_STR", "route_id": "R1", "schedule_relationship": "SCHEDULED"},
                        "stop_time_update": [],
                    },
                },
                {
                    "id": "tu-sched-int",
                    "trip_update": {
                        "trip": {"trip_id": "T_SCHED_INT", "route_id": "R1", "scheduleRelationship": 0},
                        "stop_time_update": [
                            {"stop_id": "S1", "schedule_relationship": "NO_DATA"},
                        ],
                    },
                },
                {
                    "id": "tu-canceled-str",
                    "trip_update": {
                        "trip": {"trip_id": "T_CANCELED", "route_id": "R1", "schedule_relationship": "CANCELED"},
                        "stop_time_update": [],
                    },
                },
                {
                    "id": "tu-canceled-int",
                    "trip_update": {
                        "trip": {"trip_id": "T_CANCELED_3", "route_id": "R1", "scheduleRelationship": 3},
                        "stop_time_update": [],
                    },
                },
                {
                    "id": "tu-added",
                    "trip_update": {
                        "trip": {"trip_id": "T_ADDED", "route_id": "R1", "schedule_relationship": 1},
                        "stop_time_update": [],
                    },
                },
                {
                    "id": "tu-unscheduled",
                    "trip_update": {
                        "trip": {"trip_id": "T_UNSCHED", "route_id": "R1", "schedule_relationship": "UNSCHEDULED"},
                        "stop_time_update": [],
                    },
                },
                {
                    "id": "tu-replacement",
                    "trip_update": {
                        "trip": {"trip_id": "T_REPLACE", "route_id": "R1", "schedule_relationship": 5},
                        "stop_time_update": [],
                    },
                },
                {
                    "id": "tu-duplicated",
                    "trip_update": {
                        "trip": {"trip_id": "T_DUP", "route_id": "R1", "schedule_relationship": "DUPLICATED"},
                        "stop_time_update": [],
                    },
                },
            ],
        }
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200, json=payload))) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))
            res = await client.get_bus_realtime("brescia", data_type="trip_updates", limit=20)
            assert [t["trip_id"] for t in res["trip_updates"]] == [
                "T_CANCELED",
                "T_CANCELED_3",
                "T_ADDED",
                "T_UNSCHED",
                "T_REPLACE",
                "T_DUP",
            ]
            assert res["trip_updates"][0]["schedule_relationship"] == "CANCELED"
            assert res["trip_updates"][1]["schedule_relationship"] == 3

    async def test_busone_vehicle_positions_sanitizes_null_island_and_out_of_range_coords(self, tmp_path: Path) -> None:
        payload: dict[str, Any] = {
            "header": {"timestamp": 1735042500},
            "entity": [
                {
                    "id": "vp-null-island",
                    "vehicle": {
                        "trip": {"trip_id": "T_ZERO", "route_id": "R1"},
                        "vehicle": {"id": "V_ZERO"},
                        "position": {"latitude": 0.0, "longitude": 0.0},
                    },
                },
                {
                    "id": "vp-bad-lat",
                    "vehicle": {
                        "trip": {"trip_id": "T_BADLAT", "route_id": "R1"},
                        "vehicle": {"id": "V_BADLAT"},
                        "position": {"latitude": 95.0, "longitude": 10.0},
                    },
                },
                {
                    "id": "vp-bad-lon",
                    "vehicle": {
                        "trip": {"trip_id": "T_BADLON", "route_id": "R1"},
                        "vehicle": {"id": "V_BADLON"},
                        "position": {"latitude": 45.5, "longitude": -185.0},
                    },
                },
                {
                    "id": "vp-valid",
                    "vehicle": {
                        "trip": {"trip_id": "T_OK", "route_id": "R1"},
                        "vehicle": {"id": "V_OK"},
                        "position": {"latitude": 0.01, "longitude": 0.0},
                    },
                },
            ],
        }
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200, json=payload))) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))

            res_all = await client.get_bus_realtime("brescia", data_type="vehicle_positions")
            by_vid = {v["vehicle_id"]: v for v in res_all["vehicle_positions"]}
            for bad_vid in ("V_ZERO", "V_BADLAT", "V_BADLON"):
                assert by_vid[bad_vid]["lat"] is None
                assert by_vid[bad_vid]["lon"] is None
            assert by_vid["V_OK"]["lat"] == pytest.approx(0.01)
            assert by_vid["V_OK"]["lon"] == pytest.approx(0.0)

            res_near = await client.get_bus_realtime(
                "brescia",
                data_type="vehicle_positions",
                lat=0.0,
                lon=0.0,
                radius_km=5.0,
            )
            assert [v["vehicle_id"] for v in res_near["vehicle_positions"]] == ["V_OK"]

    async def test_busone_trip_updates_rejects_proximity_params(self, tmp_path: Path) -> None:
        called = False

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal called
            called = True
            return httpx.Response(200, json={"entity": []})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))
            expected_msg = (
                r"lat/lon/radius_km proximity filtering applies only when "
                r"data_type is 'vehicle_positions' or 'both'\."
            )
            with pytest.raises(ValueError, match=expected_msg):
                await client.get_bus_realtime("brescia", data_type="trip_updates", lat=45.5, lon=10.2)
            with pytest.raises(ValueError, match=expected_msg):
                await client.get_bus_realtime("brescia", data_type="trip_updates", lat=45.5, lon=10.2, radius_km=2.0)
            assert called is False

    async def test_busone_validates_json_payload_shape(self, tmp_path: Path) -> None:
        # 1. Single-feed non-Mapping or non-list entity/entities raises UpstreamError
        for idx, bad_payload in enumerate([[], "unexpected", {"entity": "not-a-list"}, {"entities": {"bad": 1}}]):
            async with httpx.AsyncClient(
                transport=httpx.MockTransport(lambda r, body=bad_payload: httpx.Response(200, json=body))
            ) as raw:
                client = RealtimeBusesClient(HttpClient(_make_config(tmp_path / f"tu_{idx}"), client=raw))
                with pytest.raises(UpstreamError) as exc_info:
                    await client.get_bus_realtime("brescia", data_type="trip_updates")
                assert exc_info.value.source == "busone:brescia:trip_updates"

                with pytest.raises(UpstreamError) as exc_info_vp:
                    await client.get_bus_realtime("brescia", data_type="vehicle_positions")
                assert exc_info_vp.value.source == "busone:brescia:vehicle_positions"

        # 2. Partial invalid payload in data_type="both" records in errors[] and parses valid feed
        def partial_bad_handler(request: httpx.Request) -> httpx.Response:
            if "trip-updates.json" in str(request.url):
                return httpx.Response(200, json={"entity": "corrupted"})
            return httpx.Response(
                200,
                json={
                    "entity": [
                        {
                            "id": "v1",
                            "vehicle": {
                                "trip": {"trip_id": "T1", "route_id": "R1"},
                                "vehicle": {"id": "V1"},
                                "position": {"latitude": 45.5, "longitude": 10.2},
                            },
                        }
                    ]
                },
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(partial_bad_handler)) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path / "partial_bad"), client=raw))
            res = await client.get_bus_realtime("brescia", data_type="both")
            assert len(res["vehicle_positions"]) == 1
            assert res["trip_updates"] == []
            assert len(res["errors"]) == 1
            assert res["errors"][0]["source"] == "busone:brescia:trip_updates"

        # 3. Both payloads invalid in data_type="both" raises UpstreamError
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200, json=[]))) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path / "both_bad"), client=raw))
            with pytest.raises(UpstreamError) as exc_info:
                await client.get_bus_realtime("brescia", data_type="both")
            assert exc_info.value.source == "busone:brescia"

        # 4. Empty dict or {"entity": None} remains valid empty feed
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(lambda r: httpx.Response(200, json={"entity": None}))
        ) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path / "none_ent"), client=raw))
            res_empty = await client.get_bus_realtime("brescia", data_type="trip_updates")
            assert res_empty["trip_updates"] == []
            assert res_empty["total_matched"] == {"trip_updates": 0}

    async def test_busone_vp_only_partial_failure(self, tmp_path: Path) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            if "vehicle-positions.json" in str(request.url):
                return httpx.Response(503)
            return httpx.Response(
                200,
                json={
                    "entity": [
                        {
                            "id": "tu-1",
                            "trip_update": {
                                "trip": {"trip_id": "T1", "route_id": "R1"},
                                "delay": 120,
                                "stop_time_update": [{"stop_id": "S1", "arrival": {"delay": 120}}],
                            },
                        }
                    ]
                },
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))
            res = await client.get_bus_realtime("arriva", data_type="both")
            assert len(res["trip_updates"]) == 1
            assert res["vehicle_positions"] == []
            assert len(res["errors"]) == 1
            assert res["errors"][0]["source"] == "busone:arriva:vehicle_positions"
            assert res["errors"][0]["status_code"] == 503

    async def test_busone_empty_string_shadowing_containers_bearing_speed_and_single_trip_cap(
        self, tmp_path: Path
    ) -> None:
        many_stus = [
            {
                "stop_sequence": "" if i == 1 else i,
                "stopSequence": 1 if i == 1 else None,
                "stop_id": f"STOP_{i}",
                "arrival": {"delay": 30, "time": 1735042800 + i * 60},
                "schedule_relationship": "" if i == 1 else (["bad"] if i == 2 else "SCHEDULED"),
                "scheduleRelationship": "SKIPPED" if i == 1 else ("SCHEDULED" if i == 2 else None),
            }
            for i in range(1, 211)
        ]
        tu_payload: dict[str, Any] = {
            "header": {"timestamp": 1735042500},
            "entity": [
                {
                    "id": "tu-shadow",
                    "trip_update": {
                        "trip": {
                            "trip_id": "T_SHADOW",
                            "route_id": "R_SH",
                            "direction_id": "",
                            "directionId": 1,
                            "schedule_relationship": "",
                            "scheduleRelationship": "CANCELED",
                        },
                        "stop_time_update": [],
                    },
                },
                {
                    "id": "tu-single-25",
                    "trip_update": {
                        "trip": {"trip_id": "T_25", "route_id": "R_25", "direction_id": True, "directionId": 0},
                        "stop_time_update": many_stus[:25],
                    },
                },
                {
                    "id": "tu-single-210",
                    "trip_update": {
                        "trip": {"trip_id": "T_210", "route_id": "R_210"},
                        "stop_time_update": many_stus,
                    },
                },
            ],
        }
        vp_payload: dict[str, Any] = {
            "header": {"timestamp": 1735042501},
            "entity": [
                {
                    "id": "vp-bad-kinematics",
                    "vehicle": {
                        "trip": {"trip_id": "T_BAD_K", "route_id": "R1", "direction_id": "", "directionId": 0},
                        "vehicle": {"id": "V_BAD_K"},
                        "position": {"latitude": 45.54, "longitude": 10.21, "bearing": -10.0, "speed": -5.0},
                        "current_stop_sequence": "",
                        "currentStopSequence": 7,
                        "current_status": ["mutable"],
                        "currentStatus": "STOPPED_AT",
                        "occupancy_status": {"nested": "mutable"},
                    },
                },
                {
                    "id": "vp-high-bearing",
                    "vehicle": {
                        "trip": {"trip_id": "T_HIGH_B", "route_id": "R1"},
                        "vehicle": {"id": "V_HIGH_B"},
                        "position": {"latitude": 45.55, "longitude": 10.22, "bearing": 400.0, "speed": 0.0},
                        "current_status": "",
                        "currentStatus": 1,
                        "occupancy_status": True,
                        "occupancyStatus": "FEW_SEATS_AVAILABLE",
                    },
                },
                {
                    "id": "vp-boundary-ok",
                    "vehicle": {
                        "trip": {"trip_id": "T_OK_B", "route_id": "R1"},
                        "vehicle": {"id": "V_OK_B"},
                        "position": {"latitude": 45.56, "longitude": 10.23, "bearing": 360.0, "speed": 12.5},
                    },
                },
            ],
        }

        def handler(request: httpx.Request) -> httpx.Response:
            if "trip-updates.json" in str(request.url):
                return httpx.Response(200, json=tu_payload)
            return httpx.Response(200, json=vp_payload)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))

            # Empty-string shadowing resolved for schedule_relationship & direction_id
            res_tu = await client.get_bus_realtime("brescia", data_type="trip_updates")
            by_tid = {t["trip_id"]: t for t in res_tu["trip_updates"]}
            assert by_tid["T_SHADOW"]["schedule_relationship"] == "CANCELED"
            assert by_tid["T_SHADOW"]["direction_id"] == 1
            # Multi-trip query keeps MAX_STOP_UPDATES_PER_TRIP=10
            assert len(by_tid["T_25"]["stop_time_updates"]) == MAX_STOP_UPDATES_PER_TRIP
            assert by_tid["T_25"]["truncated_stop_updates"] == 15
            assert by_tid["T_25"]["direction_id"] == 0
            assert by_tid["T_25"]["stop_time_updates"][0]["stop_sequence"] == 1
            assert by_tid["T_25"]["stop_time_updates"][0]["schedule_relationship"] == "SKIPPED"
            assert by_tid["T_25"]["stop_time_updates"][1]["schedule_relationship"] == "SCHEDULED"

            # Single-trip lookup raises cap to 200 (25 stops all returned, 210 capped to 200)
            res_25 = await client.get_bus_realtime("brescia", data_type="trip_updates", trip_id="T_25")
            assert len(res_25["trip_updates"][0]["stop_time_updates"]) == 25
            assert "truncated_stop_updates" not in res_25["trip_updates"][0]

            res_210 = await client.get_bus_realtime("brescia", data_type="trip_updates", trip_id="T_210")
            assert len(res_210["trip_updates"][0]["stop_time_updates"]) == MAX_STOP_UPDATES_SINGLE_TRIP
            assert res_210["trip_updates"][0]["truncated_stop_updates"] == 10

            # Vehicle positions: bearing/speed bounds, empty-string shadowing, mutable containers rejected
            res_vp = await client.get_bus_realtime("brescia", data_type="vehicle_positions")
            by_vid = {v["vehicle_id"]: v for v in res_vp["vehicle_positions"]}
            assert by_vid["V_BAD_K"]["bearing"] is None
            assert by_vid["V_BAD_K"]["speed"] is None
            assert by_vid["V_BAD_K"]["direction_id"] == 0
            assert by_vid["V_BAD_K"]["current_stop_sequence"] == 7
            assert by_vid["V_BAD_K"]["current_status"] == "STOPPED_AT"
            assert by_vid["V_BAD_K"]["occupancy_status"] is None

            assert by_vid["V_HIGH_B"]["bearing"] is None
            assert by_vid["V_HIGH_B"]["speed"] == 0.0
            assert by_vid["V_HIGH_B"]["current_status"] == 1
            assert by_vid["V_HIGH_B"]["occupancy_status"] == "FEW_SEATS_AVAILABLE"

            assert by_vid["V_OK_B"]["bearing"] == 360.0
            assert by_vid["V_OK_B"]["speed"] == 12.5


class TestApamRealtime:
    async def test_apam_resolves_name_and_returns_candidates_and_trips(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        fixed_now = datetime(2026, 12, 24, 15, 5, tzinfo=ROME_TZ)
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
                assert request.url.params["time"] == "15:05"
                return httpx.Response(
                    200,
                    json=[
                        {
                            "tripid": "APAM_T1",
                            "courseId": "C1",
                            "routeId": "R4",
                            "routeShortName": "4C",
                            "routeLongName": "Stazione FS - Centro",
                            "arrivalTime": {"h": 0, "i": 39, "s": 0},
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
            assert res["stop"]["lat"] == pytest.approx(45.1578)
            assert res["stop"]["lon"] == pytest.approx(10.7825)
            assert "lng" not in res["stop"]
            assert res["date"] == "2026-12-24"
            assert res["time"] == "15:05"
            assert len(res["candidate_stops"]) == 2
            assert res["count"] == 1
            assert res["total_matched"] == 2
            assert len(res["incoming_trips"]) == 1
            trip = res["incoming_trips"][0]
            assert trip["route"] == "4C"
            assert trip["route_name"] == "Stazione FS - Centro"
            assert trip["trip_id"] == "APAM_T1"
            assert trip["wait_duration"] == "00:39:00"
            assert trip["countdown_str"] == "39 min"
            assert trip["estimated_arrival_time"] == "15:44"
            assert trip["estimated_arrival_datetime"] == "2026-12-24T15:44+01:00"
            assert "arrival_time" not in trip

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
            assert res["stop"]["lon"] is None
            assert "lng" not in res["stop"]
            assert res["incoming_trips"] == []
            assert "candidate_stops" not in res

    async def test_apam_empty_stop_and_limit_validation(self, tmp_path: Path) -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200))) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))
            with pytest.raises(ValueError, match="must not be empty"):
                await client.get_apam_realtime("   ")
            with pytest.raises(ValueError, match="boolean"):
                await client.get_apam_realtime("MN001", limit=False)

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
            assert res_iso["date"] == "2026-12-24"
            assert res_iso["time"] == "14:30"
            assert captured_params[-1]["date"] == "24/12/2026"
            assert captured_params[-1]["time"] == "14:30"

            res_it = await client.get_apam_realtime("MN001", date="24/12/2026", time="09:05")
            assert res_it["date"] == "2026-12-24"
            assert res_it["time"] == "09:05"
            assert captured_params[-1]["date"] == "24/12/2026"

            calls_before = len(captured_params)
            for bad_date in ("24-12-2026", "2026-02-30", "not-a-date"):
                with pytest.raises(ValueError, match=r"Invalid (?:calendar )?date"):
                    await client.get_apam_realtime("MN001", date=bad_date, time="14:30")
            for bad_time in ("25:00", "14:99", "noon"):
                with pytest.raises(ValueError, match="Invalid time"):
                    await client.get_apam_realtime("MN001", date="2026-12-24", time=bad_time)
            assert len(captured_params) == calls_before

    async def test_apam_malformed_results_and_invalid_arrival_time_guards(self, tmp_path: Path) -> None:
        # 1. Non-list results and non-object/non-list scalar in autocomplete raise UpstreamError("apam")
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(lambda r: httpx.Response(200, json={"results": "not-a-list"}))
        ) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path / "bad_ac"), client=raw))
            with pytest.raises(UpstreamError) as exc_info:
                await client.get_apam_realtime("MN001", date="24/12/2026", time="14:00")
            assert exc_info.value.source == "apam"

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(lambda r: httpx.Response(200, json="unexpected-scalar"))
        ) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path / "bad_ac_scalar"), client=raw))
            with pytest.raises(UpstreamError, match="Unexpected APAM autocomplete response format") as exc_info:
                await client.get_apam_realtime("MN001", date="24/12/2026", time="14:00")
            assert exc_info.value.source == "apam"

        # 1b. Autocomplete sanitizes Null-Island / out-of-range list coords and falls back to 'lon'
        def ac_coords_handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/it/autocomplete-stop":
                return httpx.Response(
                    200,
                    json=[
                        "non-mapping-ignored",
                        {"code": "MN_ZERO", "name": "Null Island", "lat": [0.0], "lng": [0.0]},
                        {"code": "MN_OOR", "name": "Out Of Range", "lat": [95.0], "lng": [10.0]},
                        {"code": "MN_LON", "name": "Valid Lon", "lat": [45.15], "lon": [10.78]},
                    ],
                )
            return httpx.Response(200, json=[])

        async with httpx.AsyncClient(transport=httpx.MockTransport(ac_coords_handler)) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path / "ac_coords"), client=raw))
            res_ac = await client.get_apam_realtime("MN_LON", date="24/12/2026", time="14:00")
            assert res_ac["stop"]["lat"] == pytest.approx(45.15)
            assert res_ac["stop"]["lon"] == pytest.approx(10.78)
            by_code = {c["code"]: c for c in res_ac["candidate_stops"]}
            assert by_code["MN_ZERO"]["lat"] is None and by_code["MN_ZERO"]["lon"] is None
            assert by_code["MN_OOR"]["lat"] is None and by_code["MN_OOR"]["lon"] is None

        # 2. Non-list results in incoming trips raises UpstreamError("apam")
        def bad_trips_handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/it/autocomplete-stop":
                return httpx.Response(200, json={"results": []})
            return httpx.Response(200, json={"results": 12345})

        async with httpx.AsyncClient(transport=httpx.MockTransport(bad_trips_handler)) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path / "bad_tr"), client=raw))
            with pytest.raises(UpstreamError) as exc_info:
                await client.get_apam_realtime("MN001", date="24/12/2026", time="14:00")
            assert exc_info.value.source == "apam"

        # 2b. Non-list/non-mapping scalar incoming trips payload raises UpstreamError("apam")
        for idx, raw_body in enumerate(['"unexpected-string"', "42", "null"]):

            def _scalar_handler(request: httpx.Request, body: str = raw_body) -> httpx.Response:
                if request.url.path == "/it/autocomplete-stop":
                    return httpx.Response(200, json={"results": []})
                return httpx.Response(200, text=body, headers={"content-type": "application/json"})

            async with httpx.AsyncClient(transport=httpx.MockTransport(_scalar_handler)) as raw:
                client = RealtimeBusesClient(HttpClient(_make_config(tmp_path / f"bad_scalar_{idx}"), client=raw))
                with pytest.raises(UpstreamError, match="Unexpected APAM incoming trips response format") as exc_info:
                    await client.get_apam_realtime("MN001", date="24/12/2026", time="14:00")
                assert exc_info.value.source == "apam"

        # 3. Empty {}, missing h/i/s, negative, invert=1, non-scalar [], empty-string fallbacks,
        #    non-list "trips" skipped in favor of list "results", and limit cap at 100
        trips_list: list[dict[str, Any]] = [
            {
                "tripid": "",
                "courseId": "FALLBACK_C1",
                "routeShortName": "",
                "routeId": "R_FALLBACK",
                "arrivalTime": {},
            },
            {
                "tripid": "T_NEG",
                "routeShortName": "1",
                "arrivalTime": {"h": 0, "i": -5, "s": 0},
            },
            {
                "tripid": "T_INV",
                "routeShortName": "2",
                "arrivalTime": {"h": 0, "i": 5, "s": 0, "invert": 1},
            },
            {
                "tripid": "T_LIST",
                "routeShortName": "3",
                "arrivalTime": ["bad"],
            },
            {
                "tripid": "T_BOOL",
                "routeShortName": "4",
                "arrivalTime": True,
            },
            {
                "tripid": "T_ZERO_VALID",
                "routeShortName": "5",
                "arrivalTime": {"h": 0, "i": 0, "s": 0, "invert": 0},
            },
            {
                "tripid": "T_STR",
                "routeShortName": "6",
                "arrivalTime": "12 min",
            },
        ]
        # Add 110 extra trips to verify limit cap at 100
        trips_list.extend(
            {
                "tripid": f"T_EX_{i}",
                "routeShortName": "9",
                "arrivalTime": {"h": 0, "i": 10, "s": 0},
            }
            for i in range(110)
        )

        def edge_handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/it/autocomplete-stop":
                return httpx.Response(
                    200,
                    json={"results": [{"code": "", "id": "FALLBACK_STOP", "name": "", "text": "Stop Text"}]},
                )
            return httpx.Response(
                200,
                json={"trips": "not-a-list", "results": trips_list},
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(edge_handler)) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path / "edge"), client=raw))
            res = await client.get_apam_realtime("FALLBACK_STOP", date="24/12/2026", time="14:00", limit=500)
            assert res["stop"]["code"] == "FALLBACK_STOP"
            assert res["stop"]["name"] == "Stop Text"
            assert len(res["incoming_trips"]) == 100
            assert res["total_matched"] == len(trips_list)

            by_id = {t["trip_id"]: t for t in res["incoming_trips"][:7]}
            # Empty-string fallback worked
            assert by_id["FALLBACK_C1"]["route"] == "R_FALLBACK"
            # Invalid arrivalTime variants do NOT fabricate "00:00:00" / "now"
            for bad_tid in ("FALLBACK_C1", "T_NEG", "T_INV", "T_LIST", "T_BOOL"):
                assert by_id[bad_tid]["wait_duration"] is None
                assert by_id[bad_tid]["countdown_str"] is None
                assert by_id[bad_tid]["estimated_arrival_time"] is None
            # Valid 00:00:00 with invert=0 yields "now" at 14:00
            assert by_id["T_ZERO_VALID"]["wait_duration"] == "00:00:00"
            assert by_id["T_ZERO_VALID"]["countdown_str"] == "now"
            assert by_id["T_ZERO_VALID"]["estimated_arrival_time"] == "14:00"
            # Scalar string accepted
            assert by_id["T_STR"]["wait_duration"] == "12 min"
            assert by_id["T_STR"]["countdown_str"] == "12 min"
            assert by_id["T_STR"]["estimated_arrival_time"] is None

    async def test_apam_live_bucketed_schema_list_coords_and_candidate_dedup(self, tmp_path: Path) -> None:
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
            assert res["stop"]["lon"] == pytest.approx(10.7826)
            assert "lng" not in res["stop"]
            # Duplicate 000U471 deduplicated while preserving order
            assert [c["code"] for c in res["candidate_stops"]] == ["000U471", "000U049"]
            assert res["candidate_stops"][0]["lat"] == pytest.approx(45.14208139)
            assert res["candidate_stops"][0]["lon"] == pytest.approx(10.76758222)

            assert res["total_matched"] == 2
            assert len(res["incoming_trips"]) == 2
            t0, t1 = res["incoming_trips"]
            assert t0["route"] == "35"
            assert t0["route_name"] == "Mantova-Ostiglia-Poggio Rusco"
            assert t0["direction"] == "Poggio Rusco"
            assert t0["wait_duration"] == "00:42:00"
            assert t0["countdown_str"] == "42 min"
            assert t0["estimated_arrival_time"] == "14:42"
            assert t0["trip_id"] == "035-036-0101-011461"
            assert t1["route"] == "15"
            assert t1["direction"] == "Villimpenta"
            assert t1["wait_duration"] == "04:39:00"
            assert t1["countdown_str"] == "4h 39m"
            assert t1["estimated_arrival_time"] == "18:39"

    async def test_apam_bucketed_without_0000all_flattens_and_deduplicates(self, tmp_path: Path) -> None:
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

    async def test_apam_days_divmod_dst_and_second_alignment(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # 1. Optional "d" (days), divmod carry normalization, negative days guard, and DST spring/fall transitions
        trips_for_request: list[dict[str, Any]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/it/autocomplete-stop":
                return httpx.Response(200, json={"results": []})
            return httpx.Response(200, json=trips_for_request)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))

            # Days + unnormalized minutes/seconds + negative days
            trips_for_request[:] = [
                {
                    "tripid": "T_DAYS",
                    "routeShortName": "1",
                    "arrivalTime": {"d": 1, "h": 2, "i": 90, "s": 75},
                },
                {
                    "tripid": "T_NEG_D",
                    "routeShortName": "2",
                    "arrivalTime": {"d": -1, "h": 0, "i": 5, "s": 0},
                },
            ]
            res_days = await client.get_apam_realtime("MN001", date="2026-12-24", time="10:00")
            t_days, t_neg = res_days["incoming_trips"]
            assert t_days["wait_duration"] == "27:31:15"
            assert t_days["countdown_str"] == "27h 31m"
            assert t_days["estimated_arrival_time"] == "13:31"
            assert t_days["estimated_arrival_datetime"] == "2026-12-25T13:31+01:00"
            assert t_neg["wait_duration"] is None
            assert t_neg["countdown_str"] is None
            assert t_neg["estimated_arrival_time"] is None
            assert t_neg["estimated_arrival_datetime"] is None

            # Midnight rollover (23:50 + 25m -> next day 00:15)
            trips_for_request[:] = [
                {
                    "tripid": "T_MIDNIGHT",
                    "routeShortName": "N1",
                    "arrivalTime": {"h": 0, "i": 25, "s": 0},
                }
            ]
            res_mid = await client.get_apam_realtime("MN001", date="2026-12-24", time="23:50")
            assert res_mid["incoming_trips"][0]["estimated_arrival_time"] == "00:15"
            assert res_mid["incoming_trips"][0]["estimated_arrival_datetime"] == "2026-12-25T00:15+01:00"

            # Spring-forward DST (Europe/Rome 2026-03-29: 01:30 CET + 45m = 03:15 CEST, NOT 02:15)
            trips_for_request[:] = [
                {
                    "tripid": "T_SPRING",
                    "routeShortName": "3",
                    "arrivalTime": {"h": 0, "i": 45, "s": 0},
                }
            ]
            res_spring = await client.get_apam_realtime("MN001", date="2026-03-29", time="01:30")
            assert res_spring["incoming_trips"][0]["estimated_arrival_time"] == "03:15"
            assert res_spring["incoming_trips"][0]["estimated_arrival_datetime"] == "2026-03-29T03:15+02:00"

            # Fall-back DST (Europe/Rome 2026-10-25: 02:30 CEST (fold=0) + 45m = 02:15 CET, NOT 03:15)
            trips_for_request[:] = [
                {
                    "tripid": "T_FALL",
                    "routeShortName": "4",
                    "arrivalTime": {"h": 0, "i": 45, "s": 0},
                }
            ]
            res_fall = await client.get_apam_realtime("MN001", date="2026-10-25", time="02:30")
            assert res_fall["incoming_trips"][0]["estimated_arrival_time"] == "02:15"
            assert res_fall["incoming_trips"][0]["estimated_arrival_datetime"] == "2026-10-25T02:15+01:00"

            # Fall-back DST fold=1 preserved when date & time are omitted (02:30 CET fold=1 + 45m = 03:15 CET)
            monkeypatch.setattr(
                "tpl_lombardia_mcp.realtime_buses.rome_now",
                lambda: datetime(2026, 10, 25, 2, 30, 45, tzinfo=ROME_TZ, fold=1),
            )
            res_fall_fold1 = await client.get_apam_realtime("MN001")
            assert res_fall_fold1["time"] == "02:30"
            assert res_fall_fold1["incoming_trips"][0]["estimated_arrival_time"] == "03:15"
            assert res_fall_fold1["incoming_trips"][0]["estimated_arrival_datetime"] == "2026-10-25T03:15+01:00"

            # Explicit time="14:00:45" forces base_dt second=0 to align with HH:MM "14:00" sent to APAM
            trips_for_request[:] = [
                {
                    "tripid": "T_ALIGN_EXPLICIT",
                    "routeShortName": "5A",
                    "arrivalTime": {"h": 0, "i": 5, "s": 20},
                }
            ]
            res_explicit_sec = await client.get_apam_realtime("MN001", date="2026-12-24", time="14:00:45")
            assert res_explicit_sec["time"] == "14:00"
            assert res_explicit_sec["incoming_trips"][0]["estimated_arrival_time"] == "14:05"
            assert res_explicit_sec["incoming_trips"][0]["estimated_arrival_datetime"] == "2026-12-24T14:05+01:00"

            # base_dt second=0 alignment when time is omitted and rome_now() has non-zero seconds (15:05:50)
            monkeypatch.setattr(
                "tpl_lombardia_mcp.realtime_buses.rome_now",
                lambda: datetime(2026, 12, 24, 15, 5, 50, tzinfo=ROME_TZ),
            )
            trips_for_request[:] = [
                {
                    "tripid": "T_ALIGN",
                    "routeShortName": "5",
                    "arrivalTime": {"h": 0, "i": 5, "s": 20},
                }
            ]
            res_align = await client.get_apam_realtime("MN001")
            assert res_align["time"] == "15:05"
            assert res_align["incoming_trips"][0]["estimated_arrival_time"] == "15:10"
            assert res_align["incoming_trips"][0]["estimated_arrival_datetime"] == "2026-12-24T15:10+01:00"

    async def test_apam_bucketed_without_0000all_sorts_chronologically_before_limit(self, tmp_path: Path) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/it/autocomplete-stop":
                return httpx.Response(200, json={"results": []})
            return httpx.Response(
                200,
                json={
                    "results": [
                        {
                            "key": "route_A",
                            "trips": [
                                {
                                    "tripid": "A_BAD",
                                    "routeShortName": "A",
                                    "arrivalTime": {},
                                },
                                {
                                    "tripid": "A_25M",
                                    "routeShortName": "A",
                                    "arrivalTime": {"h": 0, "i": 25, "s": 0},
                                },
                                {
                                    "tripid": "A_40M",
                                    "routeShortName": "A",
                                    "arrivalTime": {"h": 0, "i": 40, "s": 0},
                                },
                            ],
                        },
                        {
                            "key": "route_B",
                            "trips": [
                                {
                                    "tripid": "B_5M",
                                    "routeShortName": "B",
                                    "arrivalTime": {"h": 0, "i": 5, "s": 0},
                                },
                                {
                                    "tripid": "B_25M_TIE",
                                    "routeShortName": "B",
                                    "arrivalTime": {"h": 0, "i": 25, "s": 0},
                                },
                                {
                                    "tripid": "B_STR",
                                    "routeShortName": "B",
                                    "arrivalTime": "12 min",
                                },
                            ],
                        },
                    ]
                },
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))

            res_limited = await client.get_apam_realtime("MN001", date="24/12/2026", time="14:00", limit=3)
            assert res_limited["total_matched"] == 6
            assert [t["trip_id"] for t in res_limited["incoming_trips"]] == ["B_5M", "A_25M", "B_25M_TIE"]

            res_all = await client.get_apam_realtime("MN001", date="24/12/2026", time="14:00", limit=10)
            assert [t["trip_id"] for t in res_all["incoming_trips"]] == [
                "B_5M",
                "A_25M",
                "B_25M_TIE",
                "A_40M",
                "A_BAD",
                "B_STR",
            ]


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
                        "is_renting": "0",
                        "is_returning": "false",
                    },
                    {
                        "station_id": "3",
                        "num_bikes_available": 9,
                        "num_docks_available": 11,
                        "is_renting": "1",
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

            # Accent-folded query + string "0"/"false" boolean parsing
            res_q = await client.get_bikemi_stations(query="citta")
            assert res_q["count"] == 1
            assert res_q["total_matched"] == 1
            st = res_q["stations"][0]
            assert st["station_id"] == "2"
            assert st["status_available"] is True
            assert st["bikes_available"] == 4
            assert st["docks_available"] == 16
            assert st["is_renting"] is False
            assert st["is_returning"] is False
            assert "distance_km" not in st

            # Proximity search near Duomo (default radius_km=None -> 1.0 km -> Duomo & Cordusio)
            res_near = await client.get_bikemi_stations(lat=45.4642, lon=9.1900, limit=5)
            assert res_near["count"] == 2
            assert res_near["total_matched"] == 2
            assert [s["station_id"] for s in res_near["stations"]] == ["1", "3"]
            assert res_near["stations"][0]["distance_km"] == pytest.approx(0.0, abs=0.01)
            assert res_near["stations"][1]["distance_km"] > res_near["stations"][0]["distance_km"]
            assert res_near["stations"][1]["is_renting"] is True

            # Combining-mark-only query must return 0 stations instead of skipping the filter
            res_marks = await client.get_bikemi_stations(query="\u0301\u0308")
            assert res_marks["count"] == 0
            assert res_marks["total_matched"] == 0
            assert res_marks["stations"] == []
            assert res_marks["last_updated"] == 1735042500

            # Input validation raises ValueError
            with pytest.raises(ValueError, match="provided together"):
                await client.get_bikemi_stations(lat=45.46)
            with pytest.raises(ValueError, match="finite"):
                await client.get_bikemi_stations(lat=float("nan"), lon=9.19)
            with pytest.raises(ValueError, match="lat must be between -90 and 90"):
                await client.get_bikemi_stations(lat=-91.0, lon=9.19)
            with pytest.raises(ValueError, match="radius_km requires both lat and lon"):
                await client.get_bikemi_stations(query="Duomo", radius_km=0.5)
            with pytest.raises(ValueError, match="finite"):
                await client.get_bikemi_stations(lat=45.46, lon=9.19, radius_km=float("inf"))
            with pytest.raises(ValueError, match="> 0"):
                await client.get_bikemi_stations(lat=45.46, lon=9.19, radius_km=0.0)
            with pytest.raises(ValueError, match=r"<= 500\.0"):
                await client.get_bikemi_stations(lat=45.46, lon=9.19, radius_km=501.0)

    async def test_bikemi_malformed_payload_missing_status_zero_coords_and_unrounded_sort(self, tmp_path: Path) -> None:
        # 1. stations: null raises UpstreamError("bikemi")
        def null_stations_handler(request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith("/station_information.json"):
                return httpx.Response(200, json={"data": {"stations": None}})
            return httpx.Response(200, json={"data": {"stations": []}})

        async with httpx.AsyncClient(transport=httpx.MockTransport(null_stations_handler)) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path / "null"), client=raw))
            with pytest.raises(UpstreamError) as exc_info:
                await client.get_bikemi_stations()
            assert exc_info.value.source == "bikemi"

        # 2. Missing station_status -> status_available=False and None fields;
        #    lat=0.0, lon=0.0 + unrounded boundary/tie sort + limit cap at 100
        stations_info: list[dict[str, Any]] = [
            {"station_id": "OUT", "name": "Outside", "lat": 0.008997, "lon": 0.0},
            {"station_id": "FAR_TIE", "name": "Far Tie", "lat": 0.000004, "lon": 0.0},
            {"station_id": "NEAR_TIE", "name": "Near Tie", "lat": 0.000001, "lon": 0.0},
        ]
        stations_info.extend(
            {
                "station_id": f"EX_{i}",
                "name": f"Station {i:03d}",
                "lat": 2.0 + i * 0.001,
                "lon": 0.0,
            }
            for i in range(110)
        )

        def edge_handler(request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith("/station_information.json"):
                return httpx.Response(200, json={"data": {"stations": stations_info}})
            return httpx.Response(
                200,
                json={
                    "last_updated": "1735042500",
                    "data": {
                        "stations": [
                            {
                                "station_id": "NEAR_TIE",
                                "num_bikes_available": 0,
                                "num_docks_available": 5,
                                "is_renting": "0",
                                "is_returning": 1,
                            }
                        ]
                    },
                },
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(edge_handler)) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path / "edge"), client=raw))
            res_zero = await client.get_bikemi_stations(lat=0.0, lon=0.0, radius_km=1.0)
            assert res_zero["last_updated"] == 1735042500
            assert [s["station_id"] for s in res_zero["stations"]] == ["NEAR_TIE", "FAR_TIE"]

            near_st, far_st = res_zero["stations"]
            assert near_st["status_available"] is True
            assert near_st["bikes_available"] == 0
            assert near_st["docks_available"] == 5
            assert near_st["is_renting"] is False
            assert near_st["is_returning"] is True

            # FAR_TIE has no entry in station_status -> None values instead of fake 0s
            assert far_st["status_available"] is False
            assert far_st["bikes_available"] is None
            assert far_st["docks_available"] is None
            assert far_st["is_renting"] is None
            assert far_st["is_returning"] is None

            # Limit upper cap at 100
            res_cap = await client.get_bikemi_stations(limit=500)
            assert len(res_cap["stations"]) == 100
            assert res_cap["total_matched"] == len(stations_info)

    async def test_bikemi_sanitizes_coords_deduplicates_stations_and_copies_vehicle_types(self, tmp_path: Path) -> None:
        info_payload = {
            "data": {
                "stations": [
                    {
                        "station_id": "S_DUP",
                        "name": "Duomo Primo",
                        "address": "Piazza Duomo 1",
                        "lat": 0.005,
                        "lon": 0.0,
                    },
                    {
                        "station_id": "S_DUP",
                        "name": "Duomo Duplicato",
                        "address": "Piazza Duomo 2",
                        "lat": 0.006,
                        "lon": 0.0,
                    },
                    {
                        "station_id": "S_ZERO",
                        "name": "Null Island",
                        "lat": 0.0,
                        "lon": 0.0,
                    },
                    {
                        "station_id": "S_OOR",
                        "name": "Out Of Range",
                        "lat": 91.0,
                        "lon": 9.19,
                    },
                ]
            }
        }
        status_payload = {
            "last_updated": 1735042500,
            "data": {
                "stations": [
                    {
                        "station_id": "S_DUP",
                        "num_bikes_available": 7,
                        "num_docks_available": 13,
                        "is_renting": 1,
                        "is_returning": 1,
                        "vehicle_types_available": [
                            {"vehicle_type_id": "bike", "count": "5", "extra": "ignored"},
                            {"vehicle_type_id": "ebike", "count": 2},
                            "bad-entry",
                            {},
                        ],
                    }
                ]
            },
        }

        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith("/station_information.json"):
                return httpx.Response(200, json=info_payload)
            return httpx.Response(200, json=status_payload)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))

            res_all = await client.get_bikemi_stations()
            assert res_all["total_matched"] == 3
            by_id = {s["station_id"]: s for s in res_all["stations"]}
            assert by_id["S_DUP"]["name"] == "Duomo Primo"
            assert by_id["S_ZERO"]["lat"] is None and by_id["S_ZERO"]["lon"] is None
            assert by_id["S_OOR"]["lat"] is None and by_id["S_OOR"]["lon"] is None

            vts = by_id["S_DUP"]["vehicle_types_available"]
            assert vts == [
                {"vehicle_type_id": "bike", "count": 5},
                {"vehicle_type_id": "ebike", "count": 2},
            ]

            # Mutating returned vehicle_types_available must NOT corrupt cached responses
            vts[0]["count"] = 999
            vts.append({"vehicle_type_id": "mutated", "count": 1})

            res_cached = await client.get_bikemi_stations(query="Duomo")
            assert res_cached["stations"][0]["vehicle_types_available"] == [
                {"vehicle_type_id": "bike", "count": 5},
                {"vehicle_type_id": "ebike", "count": 2},
            ]

            # Proximity query near (0.0, 0.0) excludes Null Island and out-of-range stations
            res_near = await client.get_bikemi_stations(lat=0.0, lon=0.0, radius_km=2.0)
            assert [s["station_id"] for s in res_near["stations"]] == ["S_DUP"]

    async def test_direct_caller_invalid_filter_types_rejected_upfront_without_io(self, tmp_path: Path) -> None:
        calls = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal calls
            calls += 1
            return httpx.Response(500)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            http = HttpClient(_make_config(tmp_path), client=raw)
            client = RealtimeBusesClient(http)
            assert client._http is http

            for bad_val in (True, False, 1.5, ["1"]):
                with pytest.raises(ValueError, match="query must be a string or integer"):
                    await client.get_bikemi_stations(query=bad_val)  # type: ignore[arg-type]
                with pytest.raises(ValueError, match="route_id must be a string or integer"):
                    await client.get_bus_realtime("brescia", route_id=bad_val)  # type: ignore[arg-type]
                with pytest.raises(ValueError, match="stop_id must be a string or integer"):
                    await client.get_bus_realtime("brescia", stop_id=bad_val)  # type: ignore[arg-type]
                with pytest.raises(ValueError, match="trip_id must be a string or integer"):
                    await client.get_bus_realtime("brescia", trip_id=bad_val)  # type: ignore[arg-type]
                with pytest.raises(ValueError, match="stop must be a string or integer"):
                    await client.get_apam_realtime(bad_val)  # type: ignore[arg-type]

            assert calls == 0

    async def test_widened_int_identifiers_accepted_across_bus_apam_and_bikemi(self, tmp_path: Path) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            if "trip-updates.json" in url:
                return httpx.Response(
                    200,
                    json={
                        "entity": [
                            {
                                "id": "tu-1",
                                "trip_update": {
                                    "trip": {"trip_id": "202", "route_id": "42"},
                                    "delay": 60,
                                    "stop_time_update": [{"stop_id": "100", "arrival": {"delay": 60}}],
                                },
                            }
                        ]
                    },
                )
            if "vehicle-positions.json" in url:
                return httpx.Response(
                    200,
                    json={
                        "entity": [
                            {
                                "id": "vp-1",
                                "vehicle": {
                                    "trip": {"trip_id": "202", "route_id": "42"},
                                    "vehicle": {"id": "V42"},
                                    "stop_id": "100",
                                    "position": {"latitude": 45.54, "longitude": 10.21},
                                },
                            }
                        ]
                    },
                )
            if request.url.path == "/it/autocomplete-stop":
                assert request.url.params["string"] == "123"
                return httpx.Response(
                    200,
                    json={"results": [{"code": "123", "name": "Fermata 123", "lat": 45.15, "lng": 10.78}]},
                )
            if request.url.path == "/it/mappa/get-incoming-trips":
                assert request.url.params["stopCode"] == "123"
                return httpx.Response(200, json=[])
            if request.url.path.endswith("/station_information.json"):
                return httpx.Response(
                    200,
                    json={
                        "data": {
                            "stations": [
                                {
                                    "station_id": "1",
                                    "name": "Duomo",
                                    "address": "Piazza Duomo",
                                    "lat": 45.46,
                                    "lon": 9.19,
                                },
                                {
                                    "station_id": "2",
                                    "name": "Loreto",
                                    "address": "Piazzale Loreto",
                                    "lat": 45.48,
                                    "lon": 9.21,
                                },
                            ]
                        }
                    },
                )
            if request.url.path.endswith("/station_status.json"):
                return httpx.Response(
                    200,
                    json={
                        "last_updated": 1735042500,
                        "data": {
                            "stations": [
                                {
                                    "station_id": "1",
                                    "num_bikes_available": 5,
                                    "num_docks_available": 10,
                                    "is_renting": True,
                                    "is_returning": True,
                                }
                            ]
                        },
                    },
                )
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))

            res_bus = await client.get_bus_realtime("brescia", route_id=42, stop_id=100, trip_id=202)
            assert res_bus["count"] == {"trip_updates": 1, "vehicle_positions": 1}
            assert res_bus["trip_updates"][0]["route_id"] == "42"

            res_apam = await client.get_apam_realtime(123, date="2026-12-24", time="14:00")
            assert res_apam["stop"]["code"] == "123"
            assert res_apam["date"] == "2026-12-24"

            res_bikemi = await client.get_bikemi_stations(query=1)
            assert res_bikemi["count"] == 1
            assert res_bikemi["stations"][0]["station_id"] == "1"

    async def test_transient_malformed_bikemi_and_apam_payloads_do_not_poison_cache(self, tmp_path: Path) -> None:
        bikemi_info_calls = 0
        bikemi_status_calls = 0
        apam_ac_calls = 0
        apam_trips_calls = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal bikemi_info_calls, bikemi_status_calls, apam_ac_calls, apam_trips_calls
            if request.url.path.endswith("/station_information.json"):
                bikemi_info_calls += 1
                if bikemi_info_calls == 1:
                    return httpx.Response(200, json={"error": "upstream maintenance"})
                return httpx.Response(
                    200,
                    json={
                        "data": {
                            "stations": [
                                {
                                    "station_id": "1",
                                    "name": "Duomo",
                                    "address": "Piazza Duomo",
                                    "lat": 45.46,
                                    "lon": 9.19,
                                }
                            ]
                        }
                    },
                )
            if request.url.path.endswith("/station_status.json"):
                bikemi_status_calls += 1
                if bikemi_status_calls <= 2:
                    return httpx.Response(200, json={"data": {"stations": "corrupted"}})
                return httpx.Response(
                    200,
                    json={
                        "last_updated": 1735042500,
                        "data": {
                            "stations": [
                                {
                                    "station_id": "1",
                                    "num_bikes_available": 3,
                                    "num_docks_available": 7,
                                    "is_renting": True,
                                    "is_returning": True,
                                }
                            ]
                        },
                    },
                )
            if request.url.path == "/it/autocomplete-stop":
                apam_ac_calls += 1
                if apam_ac_calls == 1:
                    return httpx.Response(200, json={"error": "maintenance"})
                return httpx.Response(
                    200,
                    json={"results": [{"code": "MN001", "name": "Mantova FS", "lat": 45.15, "lng": 10.78}]},
                )
            if request.url.path == "/it/mappa/get-incoming-trips":
                apam_trips_calls += 1
                if apam_trips_calls == 1:
                    return httpx.Response(200, json={"trips": "error"})
                if apam_trips_calls == 2:
                    return httpx.Response(200, json={"data": {"error": "maintenance"}})
                return httpx.Response(
                    200,
                    json=[
                        {
                            "tripid": "APAM_RECOVERED",
                            "routeShortName": "4C",
                            "arrivalTime": {"h": 0, "i": 10, "s": 0},
                        }
                    ],
                )
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))

            # 1. BikeMi: malformed station_information fails without poisoning 3600s cache
            with pytest.raises(UpstreamError) as exc_info:
                await client.get_bikemi_stations()
            assert exc_info.value.source == "bikemi"
            assert bikemi_info_calls == 1

            # 2. BikeMi: malformed station_status on 2nd call fails without poisoning 30s cache
            with pytest.raises(UpstreamError) as exc_status:
                await client.get_bikemi_stations()
            assert exc_status.value.source == "bikemi"
            assert bikemi_info_calls == 2
            assert bikemi_status_calls == 2

            # 3. BikeMi: 3rd call reuses cached valid info, refetches valid status, and succeeds
            res_bikemi = await client.get_bikemi_stations()
            assert res_bikemi["count"] == 1
            assert res_bikemi["stations"][0]["station_id"] == "1"
            assert bikemi_info_calls == 2
            assert bikemi_status_calls == 3

            # 4. APAM autocomplete: malformed error dict raises UpstreamError without poisoning 300s cache
            with pytest.raises(UpstreamError) as exc_ac:
                await client.get_apam_realtime("Mantova", date="2026-12-24", time="14:00")
            assert exc_ac.value.source == "apam"
            assert apam_ac_calls == 1

            # 5. APAM incoming trips: malformed {"trips": "error"} and {"data": {"error": "maintenance"}} raise
            #    UpstreamError without poisoning 15s cache, then 3rd call succeeds
            with pytest.raises(UpstreamError, match="trips") as exc_trips_1:
                await client.get_apam_realtime("Mantova", date="2026-12-24", time="14:00")
            assert exc_trips_1.value.source == "apam"
            assert apam_ac_calls == 2
            assert apam_trips_calls == 1

            with pytest.raises(UpstreamError, match="data") as exc_trips_2:
                await client.get_apam_realtime("Mantova", date="2026-12-24", time="14:00")
            assert exc_trips_2.value.source == "apam"
            assert apam_ac_calls == 2
            assert apam_trips_calls == 2

            res_apam = await client.get_apam_realtime("Mantova", date="2026-12-24", time="14:00")
            assert res_apam["count"] == 1
            assert res_apam["incoming_trips"][0]["trip_id"] == "APAM_RECOVERED"
            assert apam_trips_calls == 3

    async def test_apam_unrecognized_mapping_raises_and_is_not_cached(self, tmp_path: Path) -> None:
        trips_calls = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal trips_calls
            if request.url.path == "/it/autocomplete-stop":
                return httpx.Response(
                    200,
                    json={"results": [{"code": "MN001", "name": "Mantova FS", "lat": 45.15, "lng": 10.78}]},
                )
            if request.url.path == "/it/mappa/get-incoming-trips":
                trips_calls += 1
                if trips_calls == 1:
                    return httpx.Response(200, json={"error": "maintenance"})
                if trips_calls == 2:
                    return httpx.Response(
                        200,
                        json={
                            "results": [
                                {
                                    "tripid": "APAM_OK",
                                    "routeShortName": "4C",
                                    "arrivalTime": {"h": 0, "i": 5, "s": 0},
                                }
                            ]
                        },
                    )
                return httpx.Response(200, json={"results": None})
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = RealtimeBusesClient(HttpClient(_make_config(tmp_path), client=raw))

            with pytest.raises(UpstreamError, match="Unexpected APAM incoming trips response format") as exc_info:
                await client.get_apam_realtime("Mantova", date="2026-12-24", time="14:00")
            assert exc_info.value.source == "apam"
            assert trips_calls == 1

            # Next call must refetch (error mapping was NOT cached) and succeed
            res = await client.get_apam_realtime("Mantova", date="2026-12-24", time="14:00")
            assert trips_calls == 2
            assert res["count"] == 1
            assert res["incoming_trips"][0]["trip_id"] == "APAM_OK"

            # Recognized key with value None still returns empty list cleanly
            res_empty = await client.get_apam_realtime("Mantova", date="2026-12-24", time="14:05")
            assert trips_calls == 3
            assert res_empty["count"] == 0
            assert res_empty["incoming_trips"] == []
