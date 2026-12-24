"""Mocked unit tests for RailClient (ViaggiaTreno, Trenord, LeFrecce)."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest

from tpl_lombardia_mcp.config import ROME_TZ, Config
from tpl_lombardia_mcp.http_client import HttpClient, UpstreamError
from tpl_lombardia_mcp.rail import (
    LEFRECCE_BASE,
    TRENORD_DIRETTRICI_URL,
    TRENORD_STATIONS_URL,
    VIAGGIATRENO_BASE,
    RailClient,
    format_viaggiatreno_date,
)


def _make_rail_client(tmp_path: Path, handler: Any) -> tuple[RailClient, HttpClient, httpx.AsyncClient]:
    cfg = Config(cache_dir=tmp_path)
    async_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    http = HttpClient(cfg, client=async_client)
    return RailClient(http), http, async_client


def test_format_viaggiatreno_date_winter_cet_and_summer_cest() -> None:
    # Winter (CET = GMT+0100) from Rome-aware, UTC-aware, and naive datetimes
    dt_winter_rome = datetime(2026, 12, 24, 13, 15, 0, tzinfo=ROME_TZ)
    dt_winter_utc = datetime(2026, 12, 24, 12, 15, 0, tzinfo=UTC)
    dt_winter_naive = datetime(2026, 12, 24, 13, 15, 0)

    expected_winter = "Thu%20Dec%2024%202026%2013%3A15%3A00%20GMT%2B0100"
    assert format_viaggiatreno_date(dt_winter_rome) == expected_winter
    assert format_viaggiatreno_date(dt_winter_utc) == expected_winter
    assert format_viaggiatreno_date(dt_winter_naive) == expected_winter

    # Summer DST (CEST = GMT+0200)
    dt_summer = datetime(2026, 7, 15, 9, 5, 30, tzinfo=ROME_TZ)
    assert format_viaggiatreno_date(dt_summer) == "Wed%20Jul%2015%202026%2009%3A05%3A30%20GMT%2B0200"


async def test_search_stations_merged_registry_accent_folding_and_caching(tmp_path: Path) -> None:
    calls: list[str] = []
    trenord_headers_seen: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        calls.append(url)
        if url == f"{VIAGGIATRENO_BASE}/elencoStazioni/1":
            return httpx.Response(
                200,
                json=[
                    {
                        "codiceStazione": "S01066",
                        "codReg": 1,
                        "tipoStazione": 3,
                        "lat": 45.4683,
                        "lon": 9.1756,
                        "localita": {"nomeLungo": "MILANO CADORNA", "nomeBreve": "Mi.Cadorna", "id": "S01066"},
                    },
                    {
                        "codiceStazione": "S01999",
                        "codReg": 1,
                        "tipoStazione": 3,
                        "lat": 45.5,
                        "lon": 9.2,
                        "localita": {"nomeLungo": "CITTÀ STUDI", "nomeBreve": "Città Studi", "id": "S01999"},
                    },
                ],
            )
        if url == TRENORD_STATIONS_URL:
            trenord_headers_seen.update(dict(request.headers))
            return httpx.Response(
                200,
                json=[
                    {
                        "CodiceMIR": "S01066",
                        "NomeGeoStazioni": "MILANO CADORNA",
                        "Comune": "Milano",
                        "Prov": "MI",
                        "Regione": "Lombardia",
                        "Direttrici": ["D030", "D034"],
                        "tariff_zone": "MI3a",
                        "Location": {"type": "Point", "coordinates": [9.175596, 45.468359]},
                    },
                    {
                        "NomeGeoStazioni": "SORENGO",
                        "Comune": "Sorengo",
                        "Regione": "Canton Ticino",
                        "country": "CH",
                        "Location": {"type": "Point", "coordinates": [8.9348, 45.997]},
                    },
                ],
            )
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        res = await rail.search_stations("cadorna")
        assert res["count"] == 1
        assert res["source"] == "viaggiatreno+trenord"
        st = res["stations"][0]
        assert st["station_id"] == "S01066"
        assert st["direttrici"] == ["D030", "D034"]
        assert st["tariff_zone"] == "MI3a"
        assert st["municipality"] == "Milano"
        assert pytest.approx(st["lat"], abs=1e-4) == 45.468359
        assert pytest.approx(st["lon"], abs=1e-4) == 9.175596

        # Verify required Trenord headers
        assert trenord_headers_seen.get("accept") == "application/json,*/*"
        assert "user-agent" in trenord_headers_seen

        # Accent-folded substring search hits cache (no extra HTTP requests)
        res2 = await rail.search_stations("citta")
        assert res2["count"] == 1
        assert res2["stations"][0]["station_id"] == "S01999"
        assert len(calls) == 2


async def test_search_stations_degrades_gracefully_when_trenord_fails(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == f"{VIAGGIATRENO_BASE}/elencoStazioni/1":
            return httpx.Response(
                200,
                json=[
                    {
                        "codiceStazione": "S01700",
                        "codReg": 1,
                        "lat": 45.4859,
                        "lon": 9.2043,
                        "localita": {"nomeLungo": "MILANO CENTRALE", "nomeBreve": "Mi.Centrale", "id": "S01700"},
                    }
                ],
            )
        if url == TRENORD_STATIONS_URL:
            return httpx.Response(503, text="Service Unavailable")
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        res = await rail.search_stations("Centrale")
        assert res["count"] == 1
        assert res["stations"][0]["station_id"] == "S01700"
        assert res["source"] == "viaggiatreno"
        assert "warning" in res


async def test_search_stations_degrades_gracefully_when_viaggiatreno_returns_403(
    tmp_path: Path,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url.startswith(VIAGGIATRENO_BASE):
            return httpx.Response(403, text="Access Denied (AkamaiGHost)")
        if url == TRENORD_STATIONS_URL:
            return httpx.Response(
                200,
                json=[
                    {
                        "CodiceMIR": "S01066",
                        "NomeGeoStazioni": "MILANO CADORNA",
                        "Comune": "Milano",
                        "Prov": "MI",
                        "Regione": "Lombardia",
                        "Direttrici": ["D030", "D034"],
                        "tariff_zone": "MI3a",
                        "Location": {"type": "Point", "coordinates": [9.175596, 45.468359]},
                    }
                ],
            )
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        res = await rail.search_stations("Cadorna")
        assert res["count"] == 1
        assert res["source"] == "trenord"
        assert "403" in res["warning"]
        st = res["stations"][0]
        assert st["station_id"] == "S01066"
        assert st["tariff_zone"] == "MI3a"
        assert st["direttrici"] == ["D030", "D034"]
        assert st["sources"] == ["trenord"]
        assert pytest.approx(st["lat"], abs=1e-4) == 45.468359
        assert pytest.approx(st["lon"], abs=1e-4) == 9.175596

        # Unmatched query when ViaggiaTreno fallback also 403s degrades cleanly instead of crashing
        miss = await rail.search_stations("Roma Termini")
        assert miss["count"] == 0
        assert miss["source"] == "trenord"
        assert "warning" in miss


async def test_search_stations_raises_when_both_viaggiatreno_and_trenord_fail(
    tmp_path: Path,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == f"{VIAGGIATRENO_BASE}/elencoStazioni/1":
            return httpx.Response(403, text="Access Denied")
        if url == TRENORD_STATIONS_URL:
            return httpx.Response(503, text="Service Unavailable")
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        with pytest.raises(UpstreamError) as exc_info:
            await rail.search_stations("Cadorna")
        assert exc_info.value.status_code == 403
        assert exc_info.value.hint is not None
        assert "plan_rail_trip" in exc_info.value.hint


async def test_viaggiatreno_403_board_and_train_status_include_helpful_hint(
    tmp_path: Path,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(403, text="Access Denied")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        with pytest.raises(UpstreamError) as board_exc:
            await rail.get_station_board("S01066")
        assert board_exc.value.status_code == 403
        assert board_exc.value.hint is not None
        for expected in (
            "Akamai",
            "plan_rail_trip",
            "get_trenord_direttrici",
            "gtfs_stop_ephemeris",
            "get_lombardia_stop_timetable",
        ):
            assert expected in board_exc.value.hint

        with pytest.raises(UpstreamError) as train_exc:
            await rail.get_train_status("2229")
        assert train_exc.value.status_code == 403
        assert train_exc.value.hint is not None
        assert "Akamai" in train_exc.value.hint
        assert "plan_rail_trip" in train_exc.value.hint


async def test_search_stations_non_lombardia_fallback(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == f"{VIAGGIATRENO_BASE}/elencoStazioni/1":
            return httpx.Response(200, json=[])
        if url == TRENORD_STATIONS_URL:
            return httpx.Response(200, json=[])
        if url == f"{VIAGGIATRENO_BASE}/cercaStazione/Roma%20Termini":
            return httpx.Response(
                200,
                json=[{"id": "S08409", "nomeLungo": "ROMA TERMINI", "nomeBreve": "Roma T."}],
            )
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        res = await rail.search_stations("Roma Termini")
        assert res["count"] == 1
        assert res["stations"][0]["station_id"] == "S08409"
        assert res["stations"][0]["name"] == "ROMA TERMINI"


async def test_get_station_board_by_code_departures_and_arrivals(tmp_path: Path) -> None:
    dt = datetime(2026, 12, 24, 14, 0, 0, tzinfo=ROME_TZ)
    encoded_dt = format_viaggiatreno_date(dt)

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == f"{VIAGGIATRENO_BASE}/partenze/S01700/{encoded_dt}":
            return httpx.Response(
                200,
                json=[
                    {
                        "numeroTreno": 2229,
                        "categoria": "RE",
                        "destinazione": "BERGAMO",
                        "codOrigine": "S01700",
                        "compOrarioPartenza": "14:04",
                        "ritardo": 3,
                        "binarioProgrammatoPartenzaDescrizione": "9",
                        "binarioEffettivoPartenzaDescrizione": "10",
                        "circolante": True,
                        "inStazione": True,
                        "provvedimento": 0,
                        "subTitle": "",
                    },
                    {
                        "numeroTreno": 9631,
                        "categoria": "",
                        "categoriaDescrizione": " FR",
                        "destinazione": "NAPOLI CENTRALE",
                        "codOrigine": "S01700",
                        "compOrarioPartenza": "14:10",
                        "ritardo": 0,
                        "binarioProgrammatoPartenzaDescrizione": "14",
                        "binarioEffettivoPartenzaDescrizione": None,
                        "circolante": False,
                        "inStazione": False,
                        "provvedimento": 1,
                        "subTitle": "Treno soppresso",
                    },
                ],
            )
        if url == f"{VIAGGIATRENO_BASE}/arrivi/S01700/{encoded_dt}":
            return httpx.Response(
                200,
                json=[
                    {
                        "numeroTreno": 9726,
                        "categoria": "",
                        "categoriaDescrizione": " FR",
                        "origine": "TRIESTE CENTRALE",
                        "codOrigine": "S03317",
                        "compOrarioArrivo": "14:15",
                        "ritardo": 5,
                        "binarioProgrammatoArrivoDescrizione": "7",
                        "binarioEffettivoArrivoDescrizione": "8",
                        "circolante": True,
                        "inStazione": False,
                        "provvedimento": 0,
                    }
                ],
            )
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        dep = await rail.get_station_board("s01700", board_type="departures", dt=dt, limit=1)
        assert dep["station_id"] == "S01700"
        assert dep["board_type"] == "departures"
        assert dep["count"] == 1
        assert dep["total_available"] == 2
        t0 = dep["trains"][0]
        assert t0["train_number"] == "2229"
        assert t0["category"] == "RE"
        assert t0["destination"] == "BERGAMO"
        assert t0["origin_id"] == "S01700"
        assert t0["scheduled_time"] == "14:04"
        assert t0["delay_minutes"] == 3
        assert t0["planned_platform"] == "9"
        assert t0["actual_platform"] == "10"
        assert t0["running"] is True
        assert t0["at_station"] is True
        assert t0["cancelled"] is False

        dep_all = await rail.get_station_board("S01700", board_type="departures", dt=dt, limit=10)
        assert dep_all["trains"][1]["category"] == "FR"
        assert dep_all["trains"][1]["cancelled"] is True
        assert "Treno soppresso" in (dep_all["trains"][1]["status_note"] or "")

        arr = await rail.get_station_board("S01700", board_type="arrivals", dt=dt)
        assert arr["board_type"] == "arrivals"
        assert arr["trains"][0]["origin"] == "TRIESTE CENTRALE"
        assert arr["trains"][0]["category"] == "FR"
        assert arr["trains"][0]["actual_platform"] == "8"


async def test_get_station_board_ambiguous_name_returns_candidates(tmp_path: Path) -> None:
    dt = datetime(2026, 12, 24, 14, 0, 0, tzinfo=ROME_TZ)
    encoded_dt = format_viaggiatreno_date(dt)

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == f"{VIAGGIATRENO_BASE}/elencoStazioni/1":
            return httpx.Response(
                200,
                json=[
                    {
                        "codiceStazione": "S01645",
                        "localita": {"nomeLungo": "MILANO PORTA GARIBALDI", "id": "S01645"},
                    },
                    {
                        "codiceStazione": "S01647",
                        "localita": {"nomeLungo": "MILANO PORTA GARIBALDI PASSANTE", "id": "S01647"},
                    },
                ],
            )
        if url == TRENORD_STATIONS_URL:
            return httpx.Response(200, json=[])
        if url == f"{VIAGGIATRENO_BASE}/partenze/S01645/{encoded_dt}":
            return httpx.Response(200, json=[])
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        res = await rail.get_station_board("Porta Garibaldi", dt=dt)
        assert res["station_id"] == "S01645"
        assert "candidate_stations" in res
        ids = [c["station_id"] for c in res["candidate_stations"]]
        assert ids == ["S01645", "S01647"]

        # Exact prefix match with Passante sibling also surfaces disambiguation candidates
        res_exact = await rail.get_station_board("Milano Porta Garibaldi", dt=dt)
        assert res_exact["station_id"] == "S01645"
        assert "candidate_stations" in res_exact

        with pytest.raises(ValueError):
            await rail.get_station_board("S01645", board_type="invalid", dt=dt)


async def test_get_station_board_unknown_station_raises(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[])

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        with pytest.raises(UpstreamError):
            await rail.get_station_board("Stazione Inesistente")


async def test_get_train_status_verbatim_midnight_ms_and_disambiguation(tmp_path: Path) -> None:
    requested_urls: list[str] = []
    # Intentionally non-round sentinel timestamp to prove we pass MIDNIGHT_EPOCH_MS verbatim!
    verbatim_ms = "1798066801234"
    verbatim_ms_2 = "1798066805678"

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        requested_urls.append(url)
        if url == f"{VIAGGIATRENO_BASE}/cercaNumeroTrenoTrenoAutocomplete/2229":
            return httpx.Response(
                200,
                text=(
                    f"2229 - MILANO CENTRALE - 24/12/26|2229-S01700-{verbatim_ms}\n"
                    f"2229 - BRESCIA - 24/12/26|2229-S01717-{verbatim_ms_2}\n"
                ),
            )
        if url == f"{VIAGGIATRENO_BASE}/andamentoTreno/S01700/2229/{verbatim_ms}":
            return httpx.Response(
                200,
                json={
                    "numeroTreno": 2229,
                    "categoria": "RE",
                    "origine": "MILANO CENTRALE",
                    "idOrigine": "S01700",
                    "destinazione": "BERGAMO",
                    "idDestinazione": "S01529",
                    "compOrarioPartenza": "14:04",
                    "compOrarioArrivo": "14:53",
                    "ritardo": 4,
                    "circolante": True,
                    "nonPartito": False,
                    "provvedimento": 0,
                    "stazioneUltimoRilevamento": "PIOLTELLO LIMITO",
                    "oraUltimoRilevamento": 1798118100000,
                    "fermate": [
                        {
                            "stazione": "MILANO CENTRALE",
                            "id": "S01700",
                            "tipoFermata": "P",
                            "partenza_teorica": 1798117440000,
                            "partenzaReale": 1798117680000,
                            "ritardoPartenza": 4,
                            "binarioProgrammatoPartenzaDescrizione": "9",
                            "binarioEffettivoPartenzaDescrizione": "9",
                        },
                        {
                            "stazione": "BERGAMO",
                            "id": "S01529",
                            "tipoFermata": "A",
                            "arrivo_teorico": 1798120380000,
                            "arrivoReale": None,
                            "ritardoArrivo": 4,
                            "binarioProgrammatoArrivoDescrizione": "3",
                            "binarioEffettivoArrivoDescrizione": None,
                        },
                    ],
                },
            )
        if url == f"{VIAGGIATRENO_BASE}/andamentoTreno/S01717/2229/{verbatim_ms_2}":
            return httpx.Response(
                200,
                json={
                    "numeroTreno": 2229,
                    "categoria": "R",
                    "origine": "BRESCIA",
                    "idOrigine": "S01717",
                    "destinazione": "CREMONA",
                    "idDestinazione": "S01725",
                    "ritardo": 0,
                    "circolante": True,
                    "fermate": [],
                },
            )
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        status = await rail.get_train_status(2229)
        assert f"{VIAGGIATRENO_BASE}/andamentoTreno/S01700/2229/{verbatim_ms}" in requested_urls
        assert status["origin_id"] == "S01700"
        assert status["midnight_ms"] == verbatim_ms
        assert status["delay_minutes"] == 4
        assert status["last_sighting_station"] == "PIOLTELLO LIMITO"
        assert len(status["stops"]) == 2
        assert status["stops"][0]["actual_platform"] == "9"
        assert len(status["other_candidates"]) == 1
        assert status["other_candidates"][0]["origin_id"] == "S01717"

        # Explicit origin_station_id selects second candidate with its verbatim timestamp
        status2 = await rail.get_train_status("2229", origin_station_id="s01717")
        assert status2["origin_id"] == "S01717"
        assert status2["midnight_ms"] == verbatim_ms_2
        assert "other_candidates" not in status2

        with pytest.raises(UpstreamError):
            await rail.get_train_status("2229", origin_station_id="S99999")


async def test_plan_rail_trip_lefrecce(tmp_path: Path) -> None:
    posted_body: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url.startswith(f"{LEFRECCE_BASE}/locations/search"):
            name = request.url.params.get("name", "")
            if "Cadorna" in name:
                return httpx.Response(200, json=[{"id": 830025001, "name": "Milano Cadorna"}])
            if "Malpensa" in name:
                return httpx.Response(200, json=[{"id": 830025635, "name": "Malpensa Aeroporto T1"}])
            return httpx.Response(200, json=[])
        if url == f"{LEFRECCE_BASE}/ticket/solutions":
            posted_body.update(json.loads(request.content.decode()))
            return httpx.Response(
                200,
                json={
                    "solutions": [
                        {
                            "solution": {
                                "origin": "Milano Cadorna",
                                "destination": "Malpensa Aeroporto T1",
                                "departureTime": "2026-12-24T14:27:00.000+01:00",
                                "arrivalTime": "2026-12-24T15:04:00.000+01:00",
                                "duration": "37min",
                                "status": "SALEABLE",
                                "price": {"amount": 13.0, "currency": "€", "hideAmount": False},
                                "nodes": [
                                    {
                                        "origin": "Milano Cadorna",
                                        "destination": "Malpensa Aeroporto T1",
                                        "departureTime": "2026-12-24T14:27:00.000+01:00",
                                        "arrivalTime": "2026-12-24T15:04:00.000+01:00",
                                        "train": {
                                            "acronym": "MXP",
                                            "name": "345",
                                            "description": "TRENORD 345",
                                            "denomination": "Malpensa Express",
                                        },
                                    }
                                ],
                            }
                        }
                    ]
                },
            )
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        res = await rail.plan_rail_trip(
            "Milano Cadorna",
            "Malpensa T1",
            date="2026-12-24",
            time="14:15",
            adults=2,
            regional_only=True,
            direct_only=True,
            limit=3,
        )
        assert posted_body["departureLocationId"] == 830025001
        assert posted_body["arrivalLocationId"] == 830025635
        assert posted_body["departureTime"] == "2026-12-24T14:15:00.000+01:00"
        assert posted_body["adults"] == 2
        assert posted_body["criteria"]["regionalOnly"] is True
        assert posted_body["criteria"]["noChanges"] is True
        assert posted_body["criteria"]["limit"] == 3

        assert res["source"] == "lefrecce"
        assert res["count"] == 1
        it = res["itineraries"][0]
        assert it["duration"] == "37min"
        assert it["changes"] == 0
        assert it["price"] == {"amount": 13.0, "currency": "€"}
        assert it["legs"][0]["train_acronym"] == "MXP"
        assert it["legs"][0]["train_number"] == "345"


async def test_get_trenord_direttrici_dc_r2_contract_and_html_strip(tmp_path: Path) -> None:
    calls = 0
    seen_headers: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        assert str(request.url) == TRENORD_DIRETTRICI_URL
        calls += 1
        seen_headers.update(dict(request.headers))
        return httpx.Response(
            200,
            json=[
                {
                    "nome": "D034",
                    "descrizione": "LAVENO-VARESE-SARONNO-MILANO",
                    "alert": True,
                    "severity_code": 2,
                    "news": [
                        {
                            "title": "<b>Ritardi &amp; variazioni</b>",
                            "description": (
                                "<p>Circolazione rallentata<br>tra Saronno e Bovisa."
                                "<script>bad()</script></p>"
                            ),
                            "updatedAt": "2026-12-24T10:00:00.000Z",
                        },
                        {
                            "severity_description": "info",
                            "description": "Avviso 2",
                            "date": "2026-12-24T08:00:00.000Z",
                        },
                    ],
                },
                {
                    "nome": "D005",
                    "descrizione": "BERGAMO-CARNATE-MILANO",
                    "alert": False,
                    "severity_code": 0,
                    "news": [],
                },
            ],
        )

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        res = await rail.get_trenord_direttrici(alerts_only=True, news_limit=1)
        assert seen_headers.get("accept") == "application/json,*/*"
        assert "user-agent" in seen_headers
        assert res["source"] == "trenord"
        assert res["total_direttrici"] == 2
        assert res["count"] == 1
        d0 = res["direttrici"][0]
        assert d0["code"] == "D034"
        assert d0["name"] == "LAVENO-VARESE-SARONNO-MILANO"
        assert d0["description"] == "LAVENO-VARESE-SARONNO-MILANO"
        assert d0["alert"] is True
        assert d0["severity_code"] == 2
        assert len(d0["news"]) == 1
        assert d0["news"][0]["title"] == "Ritardi & variazioni"
        assert "Circolazione rallentata" in d0["news"][0]["description"]
        assert "bad()" not in d0["news"][0]["description"]
        assert d0["news"][0]["updated_at"] == "2026-12-24T10:00:00.000Z"

        # Query filter + caching (no 2nd HTTP call within 120s)
        res_q = await rail.get_trenord_direttrici(query="bergamo", alerts_only=False)
        assert res_q["count"] == 1
        assert res_q["direttrici"][0]["code"] == "D005"
        assert calls == 1


async def test_get_train_status_not_found_and_empty_query(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text="   \nmalformed-line\n")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        with pytest.raises(UpstreamError):
            await rail.get_train_status("99999")
        with pytest.raises(ValueError):
            await rail.get_train_status("   ")
        empty = await rail.search_stations("   ")
        assert empty["count"] == 0
        assert empty["stations"] == []


async def test_plan_rail_trip_errors_and_validation(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[])

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        with pytest.raises(UpstreamError):
            await rail.plan_rail_trip("UnknownA", "UnknownB", date="24/12/2026", time="09:00")
        with pytest.raises(ValueError):
            await rail.plan_rail_trip("A", "B", date="not-a-date")
        with pytest.raises(ValueError):
            await rail.plan_rail_trip("A", "B", time="25:99")
        with pytest.raises(ValueError):
            await rail.plan_rail_trip("A", "B", adults=0)


async def test_get_train_status_prefix_collision_exact_match_and_hint(tmp_path: Path) -> None:
    requested_urls: list[str] = []
    ms_34 = "1798066801111"
    ms_3401 = "1798066802222"
    ms_342 = "1798066803333"

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        requested_urls.append(url)
        if url == f"{VIAGGIATRENO_BASE}/cercaNumeroTrenoTrenoAutocomplete/34":
            return httpx.Response(
                200,
                text=(
                    f"3401 - MILANO CENTRALE - 24/12/26|3401-S01700-{ms_3401}\n"
                    f"342 - BRESCIA - 24/12/26|342-S01717-{ms_342}\n"
                ),
            )
        if url == f"{VIAGGIATRENO_BASE}/cercaNumeroTrenoTrenoAutocomplete/35":
            # Prefix match "3501" appears BEFORE exact match "35"
            return httpx.Response(
                200,
                text=(
                    f"3501 - MILANO CENTRALE - 24/12/26|3501-S01700-{ms_3401}\n"
                    f"35 - COMO SAN GIOVANNI - 24/12/26|35-S01307-{ms_34}\n"
                ),
            )
        if url == f"{VIAGGIATRENO_BASE}/andamentoTreno/S01307/35/{ms_34}":
            return httpx.Response(
                200,
                json={
                    "numeroTreno": 35,
                    "categoria": "EC",
                    "origine": "COMO SAN GIOVANNI",
                    "idOrigine": "S01307",
                    "destinazione": "MILANO CENTRALE",
                    "idDestinazione": "S01700",
                    "ritardo": 0,
                    "circolante": True,
                    "fermate": [],
                },
            )
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        # Only prefix matches ("3401", "342") exist -> must NOT track 3401, must list them in hint
        with pytest.raises(UpstreamError) as exc_info:
            await rail.get_train_status("34")
        assert exc_info.value.source == "viaggiatreno"
        assert exc_info.value.hint is not None
        assert "3401" in exc_info.value.hint
        assert "342" in exc_info.value.hint
        assert not any("andamentoTreno" in u for u in requested_urls)

        # Prefix match "3501" before exact "35" -> selects exact "35" and omits "3501" from other_candidates
        status = await rail.get_train_status("35")
        assert status["train_number"] == "35"
        assert status["origin_id"] == "S01307"
        assert "other_candidates" not in status


async def test_get_lombardia_registry_propagates_cancelled_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rail, http, async_client = _make_rail_client(tmp_path, lambda req: httpx.Response(200, json=[]))

    async def fake_get_json(url: str, **kwargs: Any) -> Any:
        if "elencoStazioni" in url:
            raise asyncio.CancelledError("cancelled during fetch")
        return []

    monkeypatch.setattr(http, "get_json", fake_get_json)

    async with async_client:
        with pytest.raises(asyncio.CancelledError):
            await rail.search_stations("Milano")
