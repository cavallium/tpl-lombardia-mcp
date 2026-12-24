"""Mocked unit tests for MuoversiClient (Regione Lombardia /planner/api)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from tpl_lombardia_mcp.config import Config
from tpl_lombardia_mcp.http_client import HttpClient, UpstreamError
from tpl_lombardia_mcp.muoversi import BASE_URL, MuoversiClient, normalize_modes


def _make_muoversi_client(tmp_path: Path, handler: Any) -> tuple[MuoversiClient, HttpClient, httpx.AsyncClient]:
    cfg = Config(cache_dir=tmp_path)
    async_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    http = HttpClient(cfg, client=async_client)
    return MuoversiClient(http), http, async_client


def test_normalize_modes() -> None:
    assert normalize_modes(None) == ["1", "2", "3", "4", "5", "6"]
    assert normalize_modes(["train", "metro", "3", "TRAIN"]) == ["1", "2", "3"]
    assert normalize_modes(["ferry", "cableway", "tram"]) == ["5", "6", "4"]
    with pytest.raises(ValueError, match="Unknown transport mode"):
        normalize_modes(["helicopter"])


async def test_search_stops_lines_and_localities(tmp_path: Path) -> None:
    payloads: dict[str, dict[str, Any]] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path.rsplit("/", 1)[-1]
        payloads[path] = json.loads(request.content.decode())
        if path == "stopsArea":
            return httpx.Response(
                200,
                json=[{"code": "12213", "stopArea": "Milano, Duomo M1 M3", "x": "9.190313", "y": "45.464578"}],
            )
        if path == "lines":
            return httpx.Response(
                200,
                json=[{"code": "M1", "label": "Sesto FS - Rho Fiera / Bisceglie (M1)", "line": "Linea M1"}],
            )
        if path == "localities":
            return httpx.Response(200, json=[{"locality": "Bergamo"}])
        raise AssertionError(f"Unexpected path: {request.url}")

    client, _, async_client = _make_muoversi_client(tmp_path, handler)
    async with async_client:
        stops = await client.search(query="Duomo", kind="stops", limit=7)
        assert payloads["stopsArea"] == {"text": "Duomo", "maxResult": 7}
        assert stops["count"] == 1
        assert stops["results"][0]["code"] == "12213"
        assert pytest.approx(stops["results"][0]["lat"], abs=1e-4) == 45.464578

        lines = await client.search(query="M1", kind="lines", limit=5)
        assert payloads["lines"] == {"text": "M1", "maxResult": 5}
        assert lines["results"][0]["code"] == "M1"

        locs = await client.search(query="Bergamo", kind="localities", limit=4)
        assert payloads["localities"] == {"text": "Bergamo", "maxResult": 4}
        assert locs["results"][0]["name"] == "Bergamo"

        with pytest.raises(ValueError, match="Invalid kind"):
            await client.search(query="x", kind="unknown_kind")


async def test_search_nearby_uses_plural_options_and_from_date(tmp_path: Path) -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == f"{BASE_URL}/searchNearby"
        captured.update(json.loads(request.content.decode()))
        return httpx.Response(
            200,
            json={
                "stops": [
                    {
                        "id": "73142",
                        "name": "Duomo M1 M3",
                        "line": ["15", "19"],
                        "transportClass": "4",
                        "x": "9.187608",
                        "y": "45.463361",
                    },
                    {
                        "id": "73143",
                        "name": "Missori M3",
                        "line": ["M3"],
                        "transportClass": "2",
                        "x": "9.1885",
                        "y": "45.4605",
                    },
                    "ignored-non-dict",
                ],
                "parking": [],
            },
        )

    client, _, async_client = _make_muoversi_client(tmp_path, handler)
    async with async_client:
        res = await client.search(
            kind="nearby",
            lat=45.4642,
            lon=9.1900,
            max_distance_m=300,
            modes=["tram", "metro"],
            limit=1,
        )
        assert captured["stop"] == "Coordinate"
        assert captured["x"] == "9.19"
        assert captured["y"] == "45.4642"
        assert captured["rifDate"] == "0"
        assert "fromDate" in captured
        assert "date" not in captured
        assert captured["options"] == ["4", "2"]
        assert "option" not in captured
        assert captured["maxDistance"] == "300"

        assert res["kind"] == "nearby"
        assert res["count"] == 1
        assert res["total_available"] == 2
        assert res["results"][0]["name"] == "Duomo M1 M3"
        assert res["results"][0]["transport"] == "tram"

        with pytest.raises(ValueError, match="lat and lon"):
            await client.search(kind="nearby")


async def test_get_stop_timetable_uses_singular_option_and_from_date(tmp_path: Path) -> None:
    seen_tt: dict[str, Any] = {}
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        calls.append(url)
        if url == f"{BASE_URL}/stopsArea":
            return httpx.Response(
                200,
                json=[{"code": "12213", "stopArea": "Milano, Duomo M1 M3", "x": "9.190313", "y": "45.464578"}],
            )
        if url == f"{BASE_URL}/stopsTimeTables":
            seen_tt.update(json.loads(request.content.decode()))
            return httpx.Response(
                200,
                json=[
                    {
                        "id": "1",
                        "time": "14:00",
                        "line": "19",
                        "start": "MILANO, V. C. Marcello/P.za Castelli",
                        "note": "feriale",
                        "transport": "4",
                        "stops": [{"time": f"14:{i:02d}", "stop": f"Stop {i}"} for i in range(40)],
                        "principalStops": [
                            {"time": "14:11", "stop": "MILANO, V. Monti"},
                            {"time": "14:32", "stop": "MILANO, V. C. Marcello/P.za Castelli"},
                        ],
                    },
                    {
                        "id": "2",
                        "time": "14:05",
                        "line": "M1",
                        "start": "SESTO FS",
                        "note": "",
                        "transport": "2",
                        "stops": [],
                        "principalStops": [],
                    },
                    {
                        "id": "3",
                        "time": "14:10",
                        "line": "14",
                        "start": "",
                        "note": "",
                        "transport": "4",
                        "stops": [
                            {"time": "14:10", "stop": "Duomo"},
                            {"time": "14:40", "stop": "Cimitero Maggiore"},
                        ],
                        "principalStops": [],
                    },
                ],
            )
        raise AssertionError(f"Unexpected URL: {url}")

    client, _, async_client = _make_muoversi_client(tmp_path, handler)
    async with async_client:
        res = await client.get_stop_timetable(
            "Duomo",
            date="2026-12-24",
            time="14:00",
            modes=["tram", "metro"],
            max_distance_m=400,
            limit=3,
        )
        assert seen_tt == {
            "stop": "Milano, Duomo M1 M3",
            "x": "9.190313",
            "y": "45.464578",
            "rifDate": "0",
            "fromDate": "24/12/2026",
            "when": "14:00",
            "option": ["4", "2"],
            "maxDistance": "400",
        }
        assert "options" not in seen_tt
        assert "date" not in seen_tt

        assert res["date"] == "2026-12-24"
        assert res["count"] == 3
        assert res["total_available"] == 3
        dep0, dep1, dep2 = res["departures"]
        assert dep0["line"] == "19"
        assert dep0["transport"] == "tram"
        assert "origin" not in dep0
        assert dep0["destination"] == "MILANO, V. C. Marcello/P.za Castelli"
        assert "stops" not in dep0  # Giant raw stops[] omitted for compactness
        assert dep1["destination"] == "SESTO FS"
        assert "origin" not in dep1
        assert dep2["destination"] == "Cimitero Maggiore"
        assert "origin" not in dep2


async def test_plan_trip_uses_date_and_plural_options_with_locality_fallback(tmp_path: Path) -> None:
    seen_solutions: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        body = json.loads(request.content.decode())
        if url == f"{BASE_URL}/stopsArea":
            text = body["text"]
            if text == "Milano Duomo":
                return httpx.Response(
                    200,
                    json=[{"code": "12213", "stopArea": "Milano, Duomo M1 M3", "x": "9.190313", "y": "45.464578"}],
                )
            if text == "Citta Alta":
                # Simulate empty stopsArea -> triggers /localities fallback
                return httpx.Response(200, json=[])
            if text == "Bergamo Alta":
                return httpx.Response(
                    200,
                    json=[{"code": "83433", "stopArea": "Bergamo, Colle Aperto", "x": "9.6601", "y": "45.7042"}],
                )
            return httpx.Response(200, json=[])
        if url == f"{BASE_URL}/localities":
            return httpx.Response(200, json=[{"locality": "Bergamo Alta"}])
        if url == f"{BASE_URL}/solutions":
            seen_solutions.update(body)
            return httpx.Response(
                200,
                json=[
                    {
                        "id": "1",
                        "duration": "01:12",
                        "exchangesNumber": "1",
                        "departure": "Milano, Duomo M1 M3",
                        "departureTime": "14:15",
                        "arrival": "Bergamo, Colle Aperto",
                        "arrivalTime": "15:27",
                        "transports": "METROPOLITANA, TRENO",
                        "sections": [
                            {
                                "duration": "00:10",
                                "line": "M3",
                                "manager": "ATM",
                                "transportDescription": "Metropolitana",
                                "transport": "2",
                                "departure": "Duomo M3",
                                "departureTime": "14:15",
                                "arrival": "Centrale FS",
                                "arrivalTime": "14:25",
                                "stops": [{"stop": "Montenapoleone"}, {"stop": "Turati"}, {"stop": "Repubblica"}],
                            },
                            {
                                "duration": "00:49",
                                "line": "RE 2229",
                                "manager": "Trenord",
                                "transportDescription": "Treno Regionale",
                                "transport": "1",
                                "departure": "Milano Centrale",
                                "departureTime": "14:38",
                                "arrival": "Bergamo",
                                "arrivalTime": "15:27",
                                "stops": [],
                            },
                        ],
                    }
                ],
            )
        raise AssertionError(f"Unexpected URL: {url}")

    client, _, async_client = _make_muoversi_client(tmp_path, handler)
    async with async_client:
        res = await client.plan_trip(
            "Milano Duomo",
            "Citta Alta",
            date="24/12/2026",
            time="14:15",
            arrival_mode=True,
            modes=["train", "metro"],
            max_distance_m=800,
            limit=3,
        )
        assert seen_solutions == {
            "from": "Milano, Duomo M1 M3",
            "fromX": "9.190313",
            "fromY": "45.464578",
            "to": "Bergamo, Colle Aperto",
            "toX": "9.6601",
            "toY": "45.7042",
            "rifDate": "1",
            "date": "24/12/2026",
            "when": "14:15",
            "options": ["1", "2"],
            "maxDistance": "800",
        }
        assert "fromDate" not in seen_solutions
        assert "option" not in seen_solutions

        assert res["date"] == "2026-12-24"
        assert res["mode"] == "arrival"
        assert res["count"] == 1
        assert res["total_available"] == 1
        it = res["itineraries"][0]
        assert it["duration"] == "01:12"
        assert it["changes"] == 1
        assert len(it["legs"]) == 2
        assert it["legs"][0]["manager"] == "ATM"
        assert it["legs"][0]["stops_count"] == 3
        assert it["legs"][1]["mode"] == "train"


async def test_plan_trip_unresolved_location_raises_upstream_error(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[])

    client, _, async_client = _make_muoversi_client(tmp_path, handler)
    async with async_client:
        with pytest.raises(UpstreamError):
            await client.plan_trip("Nowhere XYZ", "Bergamo")


async def test_get_notices_contract_and_caching(tmp_path: Path) -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        assert str(request.url) == f"{BASE_URL}/info"
        calls += 1
        return httpx.Response(
            200,
            json={
                "notices": [
                    {"title": "Orari festività", "description": "Orario festivo il 25 dicembre."},
                    {"title": "Manutenzione", "description": "Lavori notturni."},
                ],
                "lastUpdate": "23/12/2026",
            },
        )

    client, _, async_client = _make_muoversi_client(tmp_path, handler)
    async with async_client:
        res = await client.get_notices(limit=1)
        assert res == {
            "source": "muoversi",
            "count": 1,
            "total_matched": 2,
            "notices": [
                {"title": "Orari festività", "text": "Orario festivo il 25 dicembre."},
            ],
        }
        # Cached on second call
        res2 = await client.get_notices(limit=5)
        assert res2["count"] == 2
        assert res2["total_matched"] == 2
        assert calls == 1


async def test_explicit_coords_skip_stops_area_and_validate_inputs(tmp_path: Path) -> None:
    called_paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path.rsplit("/", 1)[-1]
        called_paths.append(path)
        if path == "stopsTimeTables":
            return httpx.Response(200, json=[])
        if path == "solutions":
            body = json.loads(request.content.decode())
            assert body["rifDate"] == "0"
            assert body["fromX"] == "9.19"
            assert body["fromY"] == "45.46"
            assert body["toX"] == "9.67"
            assert body["toY"] == "45.69"
            return httpx.Response(200, json=[])
        raise AssertionError(f"Should not have called {path}")

    client, _, async_client = _make_muoversi_client(tmp_path, handler)
    async with async_client:
        tt = await client.get_stop_timetable(
            "Duomo",
            lat=45.46,
            lon=9.19,
            date="24/12/2026",
            time="08:30",
        )
        assert tt["count"] == 0
        trip = await client.plan_trip(
            "Milano",
            "Bergamo",
            origin_lat=45.46,
            origin_lon=9.19,
            destination_lat=45.69,
            destination_lon=9.67,
            date="2026-12-24",
            time="08:30:00",
        )
        assert trip["mode"] == "departure"
        assert called_paths == ["stopsTimeTables", "solutions"]

        with pytest.raises(ValueError, match="Invalid date"):
            await client.get_stop_timetable("Duomo", date="bad-date")
        with pytest.raises(ValueError, match="Invalid time"):
            await client.plan_trip("A", "B", time="99:00")
        with pytest.raises(ValueError, match="query is required"):
            await client.search(kind="stops", query="   ")


async def test_partial_coords_raise_value_error_and_nearby_echoes_clamped_distance(
    tmp_path: Path,
) -> None:
    captured_payloads: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path.rsplit("/", 1)[-1]
        if path == "searchNearby":
            captured_payloads.append(json.loads(request.content.decode()))
            return httpx.Response(200, json={"stops": []})
        raise AssertionError(f"Should not have called upstream path {path}")

    client, _, async_client = _make_muoversi_client(tmp_path, handler)
    async with async_client:
        # Partial coordinates rejected in _resolve_location (get_stop_timetable & plan_trip)
        with pytest.raises(ValueError, match="lat and lon"):
            await client.get_stop_timetable("Duomo", lat=45.46)
        with pytest.raises(ValueError, match="lat and lon"):
            await client.get_stop_timetable("Duomo", lon=9.19)
        with pytest.raises(ValueError, match="lat and lon"):
            await client.plan_trip("Milano", "Bergamo", origin_lat=45.46)
        with pytest.raises(ValueError, match="lat and lon"):
            await client.plan_trip(
                "Milano",
                "Bergamo",
                origin_lat=45.46,
                origin_lon=9.19,
                destination_lon=9.67,
            )
        with pytest.raises(ValueError, match="lat and lon"):
            await client.search(kind="nearby", lat=45.46)

        # Clamped max_distance_m echoed in nearby response and sent to upstream
        res_zero = await client.search(kind="nearby", lat=45.46, lon=9.19, max_distance_m=0)
        assert res_zero["max_distance_m"] == 1
        assert captured_payloads[-1]["maxDistance"] == "1"

        res_neg = await client.search(kind="nearby", lat=45.46, lon=9.19, max_distance_m=-250)
        assert res_neg["max_distance_m"] == 1
        assert captured_payloads[-1]["maxDistance"] == "1"


async def test_http_200_error_object_json_roots_raise_upstream_error(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"error": "upstream maintenance"})

    client, _, async_client = _make_muoversi_client(tmp_path, handler)
    async with async_client:
        for kind in ("stops", "lines", "localities"):
            with pytest.raises(UpstreamError) as exc_info:
                await client.search(query="Milano", kind=kind)
            assert exc_info.value.source == "muoversi"

        with pytest.raises(UpstreamError) as exc_nearby:
            await client.search(kind="nearby", lat=45.4642, lon=9.19)
        assert exc_nearby.value.source == "muoversi"

        with pytest.raises(UpstreamError) as exc_tt:
            await client.get_stop_timetable("Duomo", lat=45.4642, lon=9.19)
        assert exc_tt.value.source == "muoversi"

        with pytest.raises(UpstreamError) as exc_sol:
            await client.plan_trip(
                "Milano",
                "Bergamo",
                origin_lat=45.4642,
                origin_lon=9.19,
                destination_lat=45.69,
                destination_lon=9.67,
            )
        assert exc_sol.value.source == "muoversi"


async def test_non_finite_and_out_of_range_coords_raise_value_error_without_http(tmp_path: Path) -> None:
    called = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal called
        called += 1
        raise AssertionError(f"Should not have called {request.url}")

    client, _, async_client = _make_muoversi_client(tmp_path, handler)
    async with async_client:
        for bad_lat, bad_lon, pattern in (
            (float("nan"), 9.19, "finite"),
            (45.46, float("inf"), "finite"),
            (95.0, 9.19, "between -90 and 90"),
            (45.46, -181.0, "between -180 and 180"),
        ):
            with pytest.raises(ValueError, match=pattern):
                await client.search(kind="nearby", lat=bad_lat, lon=bad_lon)
            with pytest.raises(ValueError, match=pattern):
                await client.get_stop_timetable("Duomo", lat=bad_lat, lon=bad_lon)
            with pytest.raises(ValueError, match=pattern):
                await client.plan_trip("Milano", "Bergamo", origin_lat=bad_lat, origin_lon=bad_lon)
            with pytest.raises(ValueError, match=pattern):
                await client.plan_trip("Milano", "Bergamo", destination_lat=bad_lat, destination_lon=bad_lon)

        with pytest.raises(ValueError, match="max_distance_m"):
            await client.search(kind="nearby", lat=45.46, lon=9.19, max_distance_m=True)  # type: ignore[arg-type]

        assert called == 0


async def test_invalid_modes_fail_before_any_http_request(tmp_path: Path) -> None:
    called = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal called
        called += 1
        raise AssertionError(f"Should not have called {request.url}")

    client, _, async_client = _make_muoversi_client(tmp_path, handler)
    async with async_client:
        with pytest.raises(ValueError, match="Unknown transport mode"):
            await client.get_stop_timetable("Duomo", modes=["spaceship"])
        with pytest.raises(ValueError, match="Unknown transport mode"):
            await client.plan_trip("Milano", "Bergamo", modes=["spaceship"])
        with pytest.raises(ValueError, match="Unknown transport mode"):
            await client.search(kind="nearby", lat=45.46, lon=9.19, modes=["spaceship"])
        assert called == 0


async def test_plan_trip_normalizes_walking_legs(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == f"{BASE_URL}/solutions"
        return httpx.Response(
            200,
            json=[
                {
                    "duration": "00:25",
                    "exchangesNumber": "0",
                    "departure": "Duomo",
                    "departureTime": "10:00",
                    "arrival": "Cadorna",
                    "arrivalTime": "10:25",
                    "sections": [
                        {
                            "transport": "",
                            "transportDescription": "TRATTO A PIEDI",
                            "departure": "Duomo",
                            "departureTime": "10:00",
                            "arrival": "Cordusio",
                            "arrivalTime": "10:05",
                            "stops": [],
                        },
                        {
                            "transport": "0",
                            "transportDescription": "A piedi",
                            "departure": "Cordusio",
                            "departureTime": "10:05",
                            "arrival": "Cairoli",
                            "arrivalTime": "10:15",
                            "stops": [],
                        },
                        {
                            "transport": "",
                            "transportDescription": "Walk",
                            "departure": "Cairoli",
                            "departureTime": "10:15",
                            "arrival": "Cadorna",
                            "arrivalTime": "10:25",
                            "stops": [],
                        },
                    ],
                }
            ],
        )

    client, _, async_client = _make_muoversi_client(tmp_path, handler)
    async with async_client:
        res = await client.plan_trip(
            "Duomo",
            "Cadorna",
            origin_lat=45.464,
            origin_lon=9.190,
            destination_lat=45.468,
            destination_lon=9.175,
        )
        legs = res["itineraries"][0]["legs"]
        assert [leg["mode"] for leg in legs] == ["walk", "walk", "walk"]
        assert legs[0]["transport_description"] == "TRATTO A PIEDI"


async def test_locality_fallback_deduplicates_and_rejects_sentinel_coords(tmp_path: Path) -> None:
    stops_area_queries: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        body = json.loads(request.content.decode())
        if url == f"{BASE_URL}/stopsArea":
            text = body["text"]
            stops_area_queries.append(text)
            if text == "Citta Alta":
                # Only invalid / sentinel (0, 0) / out-of-range candidates -> must fall back to /localities
                return httpx.Response(
                    200,
                    json=[
                        {"stopArea": "Sentinel Zero", "x": "0", "y": "0"},
                        {"stopArea": "Out Of Range", "x": "999", "y": "45.7"},
                    ],
                )
            if text == "Bergamo Alta":
                return httpx.Response(200, json=[])
            if text == "Bergamo Centro":
                return httpx.Response(
                    200,
                    json=[{"stopArea": "Bergamo, Porta Nuova", "x": "9.6701", "y": "45.6942"}],
                )
            return httpx.Response(200, json=[])
        if url == f"{BASE_URL}/localities":
            return httpx.Response(
                200,
                json=[
                    {"locality": "Città Alta", "x": "0.0", "y": "0.0"},  # same folded as query & sentinel (0,0)
                    {"locality": "Bergamo Alta"},
                    {"locality": "BERGAMO ALTA"},
                    {"locality": "bergamo  altà"},
                    {"locality": "Bergamo Centro"},
                ],
            )
        if url == f"{BASE_URL}/solutions":
            return httpx.Response(200, json=[])
        raise AssertionError(f"Unexpected URL: {url}")

    client, _, async_client = _make_muoversi_client(tmp_path, handler)
    async with async_client:
        res = await client.plan_trip(
            "Duomo",
            "Citta Alta",
            origin_lat=45.464,
            origin_lon=9.190,
        )
        assert res["destination"] == "Bergamo, Porta Nuova"
        # "Bergamo Alta" variants were deduplicated to a single /stopsArea lookup
        assert stops_area_queries == ["Citta Alta", "Bergamo Alta", "Bergamo Centro"]


async def test_get_notices_cap_list_root_and_invalid_root(tmp_path: Path) -> None:
    mode = "invalid"
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        assert str(request.url) == f"{BASE_URL}/info"
        if mode == "invalid":
            return httpx.Response(200, json="unexpected-string-root")
        if mode == "invalid_notices_field":
            return httpx.Response(200, json={"notices": "not-a-list"})
        if mode == "list":
            return httpx.Response(
                200,
                json=[{"title": f"Notice {i}", "text": f"Body {i}"} for i in range(120)],
            )
        raise AssertionError(f"Unexpected mode: {mode}")

    client, _, async_client = _make_muoversi_client(tmp_path, handler)
    async with async_client:
        # Invalid string root -> UpstreamError and NOT cached
        with pytest.raises(UpstreamError) as exc_invalid:
            await client.get_notices()
        assert exc_invalid.value.source == "muoversi"

        # Invalid non-list "notices" field -> UpstreamError and NOT cached
        mode = "invalid_notices_field"
        with pytest.raises(UpstreamError) as exc_field:
            await client.get_notices()
        assert exc_field.value.source == "muoversi"

        # Valid list root -> succeeds, caps limit at 100 and clamps <= 0 to 1
        mode = "list"
        res_capped = await client.get_notices(limit=500)
        assert res_capped["count"] == 100
        assert res_capped["notices"][0] == {"title": "Notice 0", "text": "Body 0"}

        res_min = await client.get_notices(limit=0)
        assert res_min["count"] == 1
        assert calls == 3


async def test_blank_location_with_valid_coords_uses_coordinate_label(tmp_path: Path) -> None:
    captured_tt: dict[str, Any] = {}
    captured_sol: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path.rsplit("/", 1)[-1]
        if path == "stopsTimeTables":
            captured_tt.update(json.loads(request.content.decode()))
            return httpx.Response(200, json=[])
        if path == "solutions":
            captured_sol.update(json.loads(request.content.decode()))
            return httpx.Response(200, json=[])
        raise AssertionError(f"Unexpected path: {path}")

    client, _, async_client = _make_muoversi_client(tmp_path, handler)
    async with async_client:
        tt = await client.get_stop_timetable("   ", lat=45.4642, lon=9.1900)
        assert tt["stop"] == "Coordinate"
        assert captured_tt["stop"] == "Coordinate"

        trip = await client.plan_trip(
            "",
            "   ",
            origin_lat=45.4642,
            origin_lon=9.1900,
            destination_lat=45.6942,
            destination_lon=9.6701,
        )
        assert trip["origin"] == "Coordinate"
        assert trip["destination"] == "Coordinate"
        assert captured_sol["from"] == "Coordinate"
        assert captured_sol["to"] == "Coordinate"

        # Blank location with partial/invalid coords raises coords ValueError first
        with pytest.raises(ValueError, match="lat and lon"):
            await client.get_stop_timetable("", lat=45.4642)
        with pytest.raises(ValueError, match="lat and lon"):
            await client.plan_trip("", "Bergamo", origin_lat=45.4642)

        # Blank location with no coords raises empty location ValueError
        with pytest.raises(ValueError, match="Location query"):
            await client.get_stop_timetable("   ")
        with pytest.raises(ValueError, match="Location query"):
            await client.plan_trip("   ", "Bergamo")


async def test_leading_non_dicts_skipped_and_valid_totals_counted(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path.rsplit("/", 1)[-1]
        if path == "searchNearby":
            return httpx.Response(
                200,
                json={
                    "stops": [
                        None,
                        "bad",
                        {
                            "id": "100",
                            "name": "Duomo",
                            "line": ["M1", None, True, "   ", 15, {"bad": 1}],
                            "transportClass": "2",
                            "x": "9.19",
                            "y": "45.46",
                        },
                        {"id": "101", "name": "Cordusio", "line": ["M1"], "transportClass": "2"},
                    ]
                },
            )
        if path == "stopsArea":
            return httpx.Response(
                200,
                json=[
                    None,
                    {"code": "1", "stopArea": "Milano, Duomo", "x": "9.19", "y": "45.46"},
                    {"code": "2", "stopArea": "Milano, Cordusio", "x": "9.18", "y": "45.46"},
                ],
            )
        if path == "stopsTimeTables":
            return httpx.Response(
                200,
                json=[
                    None,
                    "invalid",
                    {
                        "time": "14:00",
                        "line": "19",
                        "start": "",
                        "transport": "4",
                        "principalStops": [
                            None,
                            {"time": "14:10", "stop": "Via Monti"},
                            {"time": "14:30", "stop": "Piazza Castelli"},
                            {"time": "14:35", "stop": "   "},
                            None,
                        ],
                        "stops": [],
                    },
                    {
                        "time": "14:05",
                        "line": "14",
                        "start": "",
                        "transport": "4",
                        "principalStops": [None, {"time": "14:10", "stop": ""}],
                        "stops": [
                            {"time": "14:10", "stop": "Duomo"},
                            {"time": "14:40", "stop": "Cimitero Maggiore"},
                            None,
                            "bad-stop",
                        ],
                    },
                ],
            )
        if path == "solutions":
            return httpx.Response(
                200,
                json=[
                    None,
                    {
                        "departure": "Milano",
                        "departureTime": "14:00",
                        "arrival": "Bergamo",
                        "arrivalTime": "15:00",
                        "duration": "01:00",
                        "exchangesNumber": "0",
                        "sections": [
                            None,
                            {
                                "transport": "1",
                                "transportDescription": "Treno",
                                "line": "RE",
                                "departure": "Milano",
                                "departureTime": "14:00",
                                "arrival": "Bergamo",
                                "arrivalTime": "15:00",
                                "stops": [None, {"stop": "Pioltello"}, "bad", {"stop": "Treviglio"}],
                            },
                        ],
                    },
                    {
                        "departure": "Milano",
                        "departureTime": "15:00",
                        "arrival": "Bergamo",
                        "arrivalTime": "16:00",
                        "sections": [],
                    },
                ],
            )
        if path == "info":
            return httpx.Response(
                200,
                json={
                    "notices": [
                        None,
                        "bad",
                        {"title": "Notice A", "description": "Body A"},
                        {"title": "Notice B", "description": "Body B"},
                    ]
                },
            )
        raise AssertionError(f"Unexpected path: {path}")

    client, _, async_client = _make_muoversi_client(tmp_path, handler)
    async with async_client:
        nearby = await client.search(kind="nearby", lat=45.46, lon=9.19, limit=1)
        assert nearby["count"] == 1
        assert nearby["results"][0]["name"] == "Duomo"
        assert nearby["results"][0]["lines"] == ["M1", "15"]

        stops = await client.search(query="Duomo", kind="stops", limit=1)
        assert stops["count"] == 1
        assert stops["results"][0]["code"] == "1"

        tt1 = await client.get_stop_timetable("Duomo", lat=45.46, lon=9.19, limit=1)
        assert tt1["count"] == 1
        assert tt1["total_available"] == 2
        assert tt1["departures"][0]["destination"] == "Piazza Castelli"

        tt2 = await client.get_stop_timetable("Duomo", lat=45.46, lon=9.19, limit=2)
        assert tt2["count"] == 2
        assert tt2["total_available"] == 2
        assert tt2["departures"][1]["destination"] == "Cimitero Maggiore"

        trip = await client.plan_trip(
            "Milano",
            "Bergamo",
            origin_lat=45.46,
            origin_lon=9.19,
            destination_lat=45.69,
            destination_lon=9.67,
            limit=1,
        )
        assert trip["count"] == 1
        assert trip["total_available"] == 2
        assert trip["itineraries"][0]["legs"][0]["stops_count"] == 2

        notices = await client.get_notices(limit=1)
        assert notices["count"] == 1
        assert notices["total_matched"] == 2
        assert notices["notices"][0]["title"] == "Notice A"


async def test_validate_max_distance_and_bare_string_modes(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError(f"Should not have called {request.url}")

    client, _, async_client = _make_muoversi_client(tmp_path, handler)
    async with async_client:
        for bad_dist in (1.9, True, False, None, float("nan"), float("inf"), "1.9"):
            with pytest.raises(ValueError, match="max_distance_m"):
                await client.search(kind="nearby", lat=45.46, lon=9.19, max_distance_m=bad_dist)  # type: ignore[arg-type]

        for bad_modes in ("train", "", b"train"):
            with pytest.raises(ValueError, match="modes"):
                normalize_modes(bad_modes)  # type: ignore[arg-type]


async def test_search_rejects_nearby_only_params_for_text_kinds(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError(f"Should not have called {request.url}")

    client, _, async_client = _make_muoversi_client(tmp_path, handler)
    async with async_client:
        with pytest.raises(ValueError, match="lat, lon, and modes apply only when kind='nearby'"):
            await client.search(kind="stops", query="Duomo", lat=45.4, lon=9.1)
        with pytest.raises(ValueError, match="lat, lon, and modes apply only when kind='nearby'"):
            await client.search(kind="stops", query="Duomo", modes=["bus"])
        with pytest.raises(ValueError, match="lat, lon, and modes apply only when kind='nearby'"):
            await client.search(kind="lines", query="M1", lat=45.4)
        with pytest.raises(ValueError, match="lat, lon, and modes apply only when kind='nearby'"):
            await client.search(kind="localities", query="Bergamo", lon=9.6)


def test_normalize_modes_integers_and_bool_rejection() -> None:
    assert normalize_modes([1, 2]) == ["1", "2"]
    assert normalize_modes((1, "bus", 6, 1)) == ["1", "3", "6"]
    for bad_seq in ([True], [False], [1.5], [None]):
        with pytest.raises(ValueError, match="Invalid transport mode"):
            normalize_modes(bad_seq)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="Unknown transport mode"):
        normalize_modes([7])


async def test_non_str_inputs_raise_value_error(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError(f"Should not have called {request.url}")

    client, _, async_client = _make_muoversi_client(tmp_path, handler)
    async with async_client:
        with pytest.raises(ValueError, match="kind"):
            await client.search(kind=123, query="Duomo")  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="query"):
            await client.search(kind="stops", query=123)  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="query"):
            await client.search(kind="nearby", lat=45.46, lon=9.19, query=123)  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="stop"):
            await client.get_stop_timetable(123)  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="stop"):
            await client.get_stop_timetable(123, lat=45.46, lon=9.19)  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="origin"):
            await client.plan_trip(123, "Bergamo")  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="destination"):
            await client.plan_trip("Milano", 123, destination_lat=45.69, destination_lon=9.67)  # type: ignore[arg-type]


async def test_get_notices_cache_immutability(tmp_path: Path) -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        assert str(request.url) == f"{BASE_URL}/info"
        calls += 1
        return httpx.Response(
            200,
            json={
                "notices": [
                    {"title": "Original Notice", "description": "Original Body"},
                ]
            },
        )

    client, _, async_client = _make_muoversi_client(tmp_path, handler)
    async with async_client:
        first = await client.get_notices()
        first["notices"][0]["title"] = "MUTATED"
        first["notices"].clear()

        second = await client.get_notices()
        assert calls == 1
        assert second["count"] == 1
        assert second["total_matched"] == 1
        assert second["notices"] == [{"title": "Original Notice", "text": "Original Body"}]


async def test_resolve_location_bounds_localities_fallback_to_five_stops_area_posts(
    tmp_path: Path,
) -> None:
    stops_area_queries: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        body = json.loads(request.content.decode())
        if url == f"{BASE_URL}/stopsArea":
            stops_area_queries.append(body["text"])
            return httpx.Response(200, json=[])
        if url == f"{BASE_URL}/localities":
            return httpx.Response(
                200,
                json=[{"locality": f"Locality {i}"} for i in range(20)],
            )
        raise AssertionError(f"Unexpected URL: {url}")

    client, _, async_client = _make_muoversi_client(tmp_path, handler)
    async with async_client:
        with pytest.raises(UpstreamError, match="Could not resolve coordinates"):
            await client.plan_trip(
                "Milano",
                "Unknown Place",
                origin_lat=45.4642,
                origin_lon=9.1900,
            )
        # 1 initial /stopsArea lookup + at most 5 /stopsArea lookups from localities[:5]
        assert stops_area_queries == [
            "Unknown Place",
            "Locality 0",
            "Locality 1",
            "Locality 2",
            "Locality 3",
            "Locality 4",
        ]


async def test_search_and_nearby_sanitize_zero_and_out_of_range_coords(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path.rsplit("/", 1)[-1]
        if path == "stopsArea":
            return httpx.Response(
                200,
                json=[
                    {"code": "1", "stopArea": "Sentinel Zero", "x": "0.0", "y": "0.0"},
                    {"code": "2", "stopArea": "Out Of Range", "x": "250.0", "y": "45.5"},
                    {"code": "3", "stopArea": "Valid Stop", "x": "9.19", "y": "45.46"},
                ],
            )
        if path == "localities":
            return httpx.Response(
                200,
                json=[
                    {"locality": "Zero Locality", "x": "0", "y": "0"},
                    {"locality": "Bad Lat Locality", "x": "9.2", "y": "95.0"},
                    {"locality": "Valid Locality", "x": "9.67", "y": "45.69"},
                ],
            )
        if path == "searchNearby":
            return httpx.Response(
                200,
                json={
                    "stops": [
                        {"id": "10", "name": "Zero Stop", "line": ["1"], "transportClass": "3", "x": "0", "y": "0"},
                        {"id": "11", "name": "Bad Lon", "line": ["2"], "transportClass": "3", "x": "-200", "y": "45.5"},
                        {
                            "id": "12",
                            "name": "Valid Nearby",
                            "line": ["3"],
                            "transportClass": "3",
                            "x": "9.19",
                            "y": "45.46",
                        },
                    ]
                },
            )
        raise AssertionError(f"Unexpected path: {path}")

    client, _, async_client = _make_muoversi_client(tmp_path, handler)
    async with async_client:
        stops = await client.search(query="Test", kind="stops")
        assert stops["results"][0]["lat"] is None and stops["results"][0]["lon"] is None
        assert stops["results"][1]["lat"] is None and stops["results"][1]["lon"] is None
        assert stops["results"][2]["lat"] == pytest.approx(45.46)
        assert stops["results"][2]["lon"] == pytest.approx(9.19)

        locs = await client.search(query="Test", kind="localities")
        assert "lat" not in locs["results"][0] and "lon" not in locs["results"][0]
        assert "lat" not in locs["results"][1] and "lon" not in locs["results"][1]
        assert locs["results"][2]["lat"] == pytest.approx(45.69)
        assert locs["results"][2]["lon"] == pytest.approx(9.67)

        nearby = await client.search(kind="nearby", lat=45.46, lon=9.19)
        assert nearby["results"][0]["lat"] is None and nearby["results"][0]["lon"] is None
        assert nearby["results"][1]["lat"] is None and nearby["results"][1]["lon"] is None
        assert nearby["results"][2]["lat"] == pytest.approx(45.46)
        assert nearby["results"][2]["lon"] == pytest.approx(9.19)


async def test_get_stop_timetable_candidate_stops_iso_date_and_valid_total_available(
    tmp_path: Path,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path.rsplit("/", 1)[-1]
        if path == "stopsArea":
            return httpx.Response(
                200,
                json=[
                    {"code": "000", "stopArea": "Invalid Zero", "x": "0", "y": "0"},
                    {"code": "101", "stopArea": "Milano, Duomo M1 M3", "x": "9.1903", "y": "45.4646"},
                    {"code": "102", "stopArea": "Monza, Duomo", "x": "9.2755", "y": "45.5845"},
                    {"code": "103", "stopArea": "Como, Duomo", "x": "9.0836", "y": "45.8117"},
                    {"code": "104", "stopArea": "Brescia, Duomo", "x": "10.2215", "y": "45.5387"},
                    {"code": "105", "stopArea": "Cremona, Duomo", "x": "10.0256", "y": "45.1335"},
                    {"code": "106", "stopArea": "Pavia, Duomo", "x": "9.1536", "y": "45.1846"},
                ],
            )
        if path == "stopsTimeTables":
            body = json.loads(request.content.decode())
            assert body["fromDate"] == "24/12/2026"
            return httpx.Response(
                200,
                json=[
                    None,
                    "malformed",
                    {"time": "14:00", "line": "M1", "start": "SESTO FS", "transport": "2"},
                    {"time": "14:05", "line": "M3", "start": "COMASINA", "transport": "2"},
                ],
            )
        raise AssertionError(f"Unexpected path: {path}")

    client, _, async_client = _make_muoversi_client(tmp_path, handler)
    async with async_client:
        res = await client.get_stop_timetable("Duomo", date="24/12/2026", time="14:00", limit=1)
        assert res["date"] == "2026-12-24"
        assert res["count"] == 1
        assert res["total_available"] == 2
        assert "candidate_stops" in res
        assert len(res["candidate_stops"]) == 5
        assert res["candidate_stops"][0] == {
            "code": "101",
            "name": "Milano, Duomo M1 M3",
            "lat": 45.4646,
            "lon": 9.1903,
        }
        assert [c["code"] for c in res["candidate_stops"]] == ["101", "102", "103", "104", "105"]
