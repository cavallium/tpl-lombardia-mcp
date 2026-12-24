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
    _quote_path_segment,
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
    dt_winter_naive = datetime(2026, 12, 24, 13, 15, 0, tzinfo=ROME_TZ).replace(tzinfo=None)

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
        if url == f"{VIAGGIATRENO_BASE}/cercaStazione/roma%20termini":
            return httpx.Response(
                200,
                json=[{"id": "S08409", "nomeLungo": "ROMA TERMINI", "nomeBreve": "Roma T."}],
            )
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        res = await rail.search_stations("Roma Termini")
        assert res["count"] == 1
        assert res["total_matched"] == 1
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

        with pytest.raises(ValueError, match="board_type"):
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
            if "cadorna" in name.lower():
                return httpx.Response(200, json=[{"id": 830025001, "name": "Milano Cadorna"}])
            if "malpensa" in name.lower():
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


async def test_get_trenord_direttrici_contract_and_html_strip(tmp_path: Path) -> None:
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
                                "<p>Circolazione rallentata<br>tra Saronno e Bovisa.<script>bad()</script></p>"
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
        with pytest.raises(ValueError, match="train_number"):
            await rail.get_train_status("   ")
        with pytest.raises(ValueError, match="query must not be empty"):
            await rail.search_stations("   ")
        with pytest.raises(ValueError, match="query must not be empty"):
            await rail.search_stations("")


async def test_plan_rail_trip_errors_and_validation(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[])

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        with pytest.raises(UpstreamError):
            await rail.plan_rail_trip("UnknownA", "UnknownB", date="24/12/2026", time="09:00")
        with pytest.raises(ValueError, match="Invalid date"):
            await rail.plan_rail_trip("A", "B", date="not-a-date")
        with pytest.raises(ValueError, match="Invalid time"):
            await rail.plan_rail_trip("A", "B", time="25:99")
        with pytest.raises(ValueError, match="adults"):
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


async def test_provvedimento_stringified_and_boolean_handling(tmp_path: Path) -> None:
    dt = datetime(2026, 12, 24, 14, 0, 0, tzinfo=ROME_TZ)
    encoded_dt = format_viaggiatreno_date(dt)
    ms = "1798066801234"

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == f"{VIAGGIATRENO_BASE}/partenze/S01700/{encoded_dt}":
            return httpx.Response(
                200,
                json=[
                    {
                        "numeroTreno": 1001,
                        "categoria": "R",
                        "destinazione": "COMO",
                        "compOrarioPartenza": "14:05",
                        "provvedimento": "1",
                        "subTitle": "Soppresso",
                    },
                    {
                        "numeroTreno": 1002,
                        "categoria": "R",
                        "destinazione": "LECCO",
                        "compOrarioPartenza": "14:10",
                        "provvedimento": "3",
                        "subTitle": "",
                    },
                    {
                        "numeroTreno": 1003,
                        "categoria": "R",
                        "destinazione": "BERGAMO",
                        "compOrarioPartenza": "14:15",
                        "provvedimento": "2",
                        "subTitle": "Limitato",
                    },
                    {
                        "numeroTreno": 1004,
                        "categoria": "R",
                        "destinazione": "BRESCIA",
                        "compOrarioPartenza": "14:20",
                        "provvedimento": True,
                        "subTitle": "",
                    },
                ],
            )
        if url == f"{VIAGGIATRENO_BASE}/cercaNumeroTrenoTrenoAutocomplete/1004":
            return httpx.Response(200, text=f"1004 - MILANO|1004-S01700-{ms}\n")
        if url == f"{VIAGGIATRENO_BASE}/andamentoTreno/S01700/1004/{ms}":
            return httpx.Response(
                200,
                json={
                    "numeroTreno": 1004,
                    "categoria": "R",
                    "origine": "MILANO",
                    "destinazione": "BRESCIA",
                    "provvedimento": True,
                    "subTitle": "",
                    "fermate": [],
                },
            )
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        board = await rail.get_station_board("S01700", dt=dt)
        t1, t2, t3, t4 = board["trains"]
        assert t1["cancelled"] is True
        assert t1["status_note"] == "Cancelled - Soppresso"
        assert t2["cancelled"] is True
        assert t2["status_note"] == "Cancelled"
        assert t3["cancelled"] is False
        assert t3["status_note"] == "Partially cancelled - Limitato"
        assert t4["cancelled"] is False
        assert t4["status_note"] is None

        status = await rail.get_train_status("1004")
        assert status["cancelled"] is False
        assert status["status_note"] is None


async def test_epoch_ms_huge_float_string_and_boolean_coercion(tmp_path: Path) -> None:
    ms = "1798066801234"

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == f"{VIAGGIATRENO_BASE}/cercaNumeroTrenoTrenoAutocomplete/2229":
            return httpx.Response(200, text=f"2229 - MILANO|2229-S01700-{ms}\n")
        if url == f"{VIAGGIATRENO_BASE}/andamentoTreno/S01700/2229/{ms}":
            return httpx.Response(
                200,
                json={
                    "numeroTreno": 2229,
                    "categoria": "RE",
                    "origine": "MILANO",
                    "destinazione": "BERGAMO",
                    "orarioPartenza": "1798118100000.0",
                    "orarioArrivo": 10**20,
                    "oraUltimoRilevamento": True,
                    "fermate": [
                        {
                            "stazione": "MILANO",
                            "partenza_teorica": "1798118100000.0",
                            "partenzaReale": False,
                            "arrivo_teorico": 10**22,
                            "arrivoReale": "not-a-timestamp",
                        }
                    ],
                },
            )
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        status = await rail.get_train_status("2229")
        assert status["scheduled_departure"] == "14:15"
        assert status["scheduled_arrival"] is None
        assert status["last_sighting_time"] is None
        stop = status["stops"][0]
        assert stop["scheduled_departure"] == "14:15"
        assert stop["actual_departure"] is None
        assert stop["scheduled_arrival"] is None
        assert stop["actual_arrival"] is None


async def test_non_list_direttrici_and_fermate_are_safely_ignored(tmp_path: Path) -> None:
    ms = "1798066801234"

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == f"{VIAGGIATRENO_BASE}/elencoStazioni/1":
            return httpx.Response(200, json=[])
        if url == TRENORD_STATIONS_URL:
            return httpx.Response(
                200,
                json=[
                    {
                        "CodiceMIR": "S01066",
                        "NomeGeoStazioni": "MILANO CADORNA",
                        "Direttrici": "D034",
                    },
                    {
                        "CodiceMIR": "S01700",
                        "NomeGeoStazioni": "MILANO CENTRALE",
                        "Direttrici": 123,
                    },
                ],
            )
        if url == f"{VIAGGIATRENO_BASE}/cercaNumeroTrenoTrenoAutocomplete/2229":
            return httpx.Response(200, text=f"2229 - MILANO|2229-S01700-{ms}\n")
        if url == f"{VIAGGIATRENO_BASE}/andamentoTreno/S01700/2229/{ms}":
            return httpx.Response(
                200,
                json={
                    "numeroTreno": 2229,
                    "origine": "MILANO",
                    "destinazione": "BERGAMO",
                    "fermate": "not-a-list",
                },
            )
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        res = await rail.search_stations("Milano")
        assert res["count"] == 2
        for st in res["stations"]:
            assert "direttrici" not in st

        status = await rail.get_train_status("2229")
        assert status["stops"] == []


async def test_malformed_non_list_json_does_not_poison_cache(tmp_path: Path) -> None:
    vt_calls = 0
    tn_calls = 0
    cerca_calls = 0
    lf_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal vt_calls, tn_calls, cerca_calls, lf_calls
        url = str(request.url)
        if url == f"{VIAGGIATRENO_BASE}/elencoStazioni/1":
            vt_calls += 1
            if vt_calls == 1:
                return httpx.Response(200, json={"error": "temporary glitch"})
            return httpx.Response(
                200,
                json=[{"codiceStazione": "S01700", "localita": {"nomeLungo": "MILANO CENTRALE", "id": "S01700"}}],
            )
        if url == TRENORD_STATIONS_URL:
            tn_calls += 1
            if tn_calls == 1:
                return httpx.Response(200, json={"error": "temporary glitch"})
            return httpx.Response(200, json=[])
        if url == f"{VIAGGIATRENO_BASE}/cercaStazione/roma":
            cerca_calls += 1
            if cerca_calls == 1:
                return httpx.Response(200, json={"error": "bad"})
            return httpx.Response(200, json=[{"id": "S08409", "nomeLungo": "ROMA TERMINI"}])
        if url.startswith(f"{LEFRECCE_BASE}/locations/search"):
            lf_calls += 1
            if lf_calls == 1:
                return httpx.Response(200, json={"error": "bad"})
            return httpx.Response(200, json=[{"id": 830001700, "name": "Milano Centrale"}])
        if url == f"{LEFRECCE_BASE}/ticket/solutions":
            return httpx.Response(200, json={"solutions": []})
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        # 1) Registry non-list payloads fail and are NOT cached for 6h
        with pytest.raises(UpstreamError):
            await rail.search_stations("Milano")
        res = await rail.search_stations("Milano")
        assert res["count"] == 1
        assert vt_calls == 2
        assert tn_calls == 2

        # 2) cercaStazione fallback non-list payload is NOT cached
        miss = await rail.search_stations("Roma")
        assert miss["count"] == 0
        hit = await rail.search_stations("Roma")
        assert hit["count"] == 1
        assert hit["stations"][0]["station_id"] == "S08409"
        assert cerca_calls == 2

        # 3) LeFrecce locations/search non-list payload is NOT cached
        with pytest.raises(UpstreamError):
            await rail.plan_rail_trip("Milano Centrale", "830025001")
        trip = await rail.plan_rail_trip("Milano Centrale", "830025001")
        assert trip["origin"]["id"] == 830001700
        assert lf_calls == 2


async def test_combining_mark_only_queries_return_zero_matches(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == TRENORD_DIRETTRICI_URL:
            return httpx.Response(
                200,
                json=[
                    {"nome": "D001", "descrizione": "MILANO-BERGAMO", "alert": False, "severity_code": 0, "news": []}
                ],
            )
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        stations = await rail.search_stations("\u0301\u0308")
        assert stations["count"] == 0
        assert stations["stations"] == []

        direttrici = await rail.get_trenord_direttrici(query="\u0301")
        assert direttrici["count"] == 0
        assert direttrici["total_direttrici"] == 1
        assert direttrici["direttrici"] == []


async def test_url_encoding_of_path_segments_and_midnight_ms_validation(tmp_path: Path) -> None:
    dt = datetime(2026, 12, 24, 14, 0, 0, tzinfo=ROME_TZ)
    encoded_dt = format_viaggiatreno_date(dt)
    requested_urls: list[str] = []
    valid_ms = "1798066801234"

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        requested_urls.append(url)
        if url == f"{VIAGGIATRENO_BASE}/elencoStazioni/1":
            return httpx.Response(
                200,
                json=[
                    {"codiceStazione": "S01700/A#1", "localita": {"nomeLungo": "SPECIAL STATION", "id": "S01700/A#1"}}
                ],
            )
        if url == TRENORD_STATIONS_URL:
            return httpx.Response(200, json=[])
        if url == f"{VIAGGIATRENO_BASE}/partenze/S01700%2FA%231/{encoded_dt}":
            return httpx.Response(200, json=[])
        if url == f"{VIAGGIATRENO_BASE}/cercaNumeroTrenoTrenoAutocomplete/2229%2F1":
            return httpx.Response(200, text=f"2229/1 - MILANO|2229/1-S01700/A-{valid_ms}\n")
        if url == f"{VIAGGIATRENO_BASE}/andamentoTreno/S01700%2FA/2229%2F1/{valid_ms}":
            return httpx.Response(200, json={"numeroTreno": "2229/1", "origine": "MILANO", "destinazione": "BERGAMO"})
        if url == f"{VIAGGIATRENO_BASE}/cercaNumeroTrenoTrenoAutocomplete/999":
            return httpx.Response(200, text="999 - MILANO|999-S01700-179806680123²\n")
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        board = await rail.get_station_board("Special Station", dt=dt)
        assert board["station_id"] == "S01700/A#1"
        assert f"{VIAGGIATRENO_BASE}/partenze/S01700%2FA%231/{encoded_dt}" in requested_urls

        status = await rail.get_train_status("2229/1")
        assert status["train_number"] == "2229/1"
        assert f"{VIAGGIATRENO_BASE}/andamentoTreno/S01700%2FA/2229%2F1/{valid_ms}" in requested_urls

        with pytest.raises(UpstreamError, match="Invalid midnight timestamp"):
            await rail.get_train_status("999")
        assert not any("andamentoTreno/S01700/999" in u for u in requested_urls)


async def test_lefrecce_non_numeric_id_and_unicode_digit_query(tmp_path: Path) -> None:
    queried_names: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url.startswith(f"{LEFRECCE_BASE}/locations/search"):
            name = request.url.params.get("name", "")
            queried_names.append(name)
            if name == "²":
                return httpx.Response(200, json=[])
            if name == "badid":
                return httpx.Response(200, json=[{"id": "not-an-int", "name": "BadId"}, {"id": True, "name": "BoolId"}])
            return httpx.Response(200, json=[{"id": 830001700, "name": "Milano Centrale"}])
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        # Unicode superscript "²" is NOT treated as numeric station ID; goes to locations/search -> UpstreamError
        with pytest.raises(UpstreamError) as exc_unicode:
            await rail.plan_rail_trip("²", "Milano Centrale")
        assert exc_unicode.value.source == "lefrecce"
        assert "²" in queried_names

        # Non-numeric / boolean IDs in upstream payload raise UpstreamError (not ValueError/TypeError)
        with pytest.raises(UpstreamError) as exc_bad_id:
            await rail.plan_rail_trip("BadId", "830001700")
        assert exc_bad_id.value.source == "lefrecce"


async def test_trenord_news_no_double_unescape_and_heading_separator(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == TRENORD_DIRETTRICI_URL
        return httpx.Response(
            200,
            json=[
                {
                    "nome": "D034",
                    "descrizione": "MILANO-VARESE",
                    "alert": True,
                    "severity_code": 1,
                    "news": [
                        {
                            "title": "<h1>Avviso</h1><p>Circolazione</p>",
                            "description": "A &amp;amp; B &amp;lt;tag&amp;gt;",
                            "updatedAt": "2026-12-24T12:00:00Z",
                        }
                    ],
                }
            ],
        )

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        res = await rail.get_trenord_direttrici()
        news0 = res["direttrici"][0]["news"][0]
        assert news0["title"] == "Avviso Circolazione"
        assert news0["description"] == "A &amp; B &lt;tag&gt;"


async def test_get_train_status_preserves_other_candidates_for_same_origin(tmp_path: Path) -> None:
    ms_yesterday = "1797980400000"
    ms_today = "1798066800000"

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == f"{VIAGGIATRENO_BASE}/cercaNumeroTrenoTrenoAutocomplete/2229":
            return httpx.Response(
                200,
                text=(
                    f"2229 - MILANO CENTRALE - 23/12/26|2229-S01700-{ms_yesterday}\n"
                    f"2229 - MILANO CENTRALE - 24/12/26|2229-S01700-{ms_today}\n"
                ),
            )
        if url == f"{VIAGGIATRENO_BASE}/andamentoTreno/S01700/2229/{ms_yesterday}":
            return httpx.Response(
                200,
                json={
                    "numeroTreno": 2229,
                    "origine": "MILANO CENTRALE",
                    "idOrigine": "S01700",
                    "destinazione": "BERGAMO",
                },
            )
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        status = await rail.get_train_status("2229", origin_station_id="S01700")
        assert status["midnight_ms"] == ms_yesterday
        assert "other_candidates" in status
        assert len(status["other_candidates"]) == 1
        assert status["other_candidates"][0]["midnight_ms"] == ms_today


async def test_partial_trenord_coords_do_not_overwrite_viaggiatreno_coords(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == f"{VIAGGIATRENO_BASE}/elencoStazioni/1":
            return httpx.Response(
                200,
                json=[
                    {
                        "codiceStazione": "S01066",
                        "lat": 45.4683,
                        "lon": 9.1756,
                        "localita": {"nomeLungo": "MILANO CADORNA", "id": "S01066"},
                    }
                ],
            )
        if url == TRENORD_STATIONS_URL:
            return httpx.Response(
                200,
                json=[
                    {
                        "CodiceMIR": "S01066",
                        "NomeGeoStazioni": "MILANO CADORNA",
                        "Location": {"type": "Point", "coordinates": [9.9999, None]},
                    }
                ],
            )
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        res = await rail.search_stations("Cadorna")
        st = res["stations"][0]
        assert pytest.approx(st["lat"], abs=1e-4) == 45.4683
        assert pytest.approx(st["lon"], abs=1e-4) == 9.1756


async def test_input_validation_adults_train_number_news_limit(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError(f"Should not have made HTTP call to {request.url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        for bad_adults in (float("nan"), 1.5, None, True, False, "2", 0, -1, 21):
            with pytest.raises(ValueError, match="adults"):
                await rail.plan_rail_trip("Milano", "Bergamo", adults=bad_adults)  # type: ignore[arg-type]

        for bad_train in (None, True, False, -5, 0, "0", "-5", 1.5):
            with pytest.raises(ValueError, match="train_number"):
                await rail.get_train_status(bad_train)  # type: ignore[arg-type]

        for bad_news_limit in (None, True, False, float("inf"), float("-inf"), float("nan"), 1.5, "abc"):
            with pytest.raises(ValueError, match="news_limit"):
                await rail.get_trenord_direttrici(news_limit=bad_news_limit)  # type: ignore[arg-type]


async def test_leading_non_dicts_skipped_and_excluded_from_totals(tmp_path: Path) -> None:
    dt = datetime(2026, 12, 24, 14, 0, 0, tzinfo=ROME_TZ)
    encoded_dt = format_viaggiatreno_date(dt)

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == f"{VIAGGIATRENO_BASE}/partenze/S01700/{encoded_dt}":
            return httpx.Response(
                200,
                json=[
                    None,
                    "bad-entry",
                    {
                        "numeroTreno": 2229,
                        "categoria": "RE",
                        "destinazione": "BERGAMO",
                        "compOrarioPartenza": "14:04",
                        "ritardo": 2,
                    },
                    {
                        "numeroTreno": 2231,
                        "categoria": "RE",
                        "destinazione": "BRESCIA",
                        "compOrarioPartenza": "14:30",
                        "ritardo": 0,
                    },
                ],
            )
        if url == f"{LEFRECCE_BASE}/ticket/solutions":
            return httpx.Response(
                200,
                json={
                    "solutions": [
                        None,
                        123,
                        {
                            "solution": {
                                "origin": "Milano Centrale",
                                "destination": "Bergamo",
                                "departureTime": "2026-12-24T14:05:00.000+01:00",
                                "arrivalTime": "2026-12-24T14:53:00.000+01:00",
                                "duration": "48min",
                                "nodes": [],
                            }
                        },
                        {
                            "solution": {
                                "origin": "Milano Centrale",
                                "destination": "Bergamo",
                                "departureTime": "2026-12-24T15:05:00.000+01:00",
                                "arrivalTime": "2026-12-24T15:53:00.000+01:00",
                                "duration": "48min",
                                "nodes": [],
                            }
                        },
                    ]
                },
            )
        if url == TRENORD_DIRETTRICI_URL:
            return httpx.Response(
                200,
                json=[
                    None,
                    {
                        "nome": "D005",
                        "descrizione": "MILANO-BERGAMO",
                        "alert": True,
                        "severity_code": 1,
                        "news": [
                            None,
                            "garbage",
                            {"title": "Avviso 1", "description": "Testo 1", "updatedAt": "2026-12-24T10:00:00Z"},
                            {"title": "Avviso 2", "description": "Testo 2", "updatedAt": "2026-12-24T11:00:00Z"},
                        ],
                    },
                ],
            )
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        board = await rail.get_station_board("S01700", dt=dt, limit=1)
        assert board["count"] == 1
        assert board["total_available"] == 2
        assert board["trains"][0]["train_number"] == "2229"

        trip = await rail.plan_rail_trip("830001700", "830001529", date="2026-12-24", time="14:00", limit=1)
        assert trip["count"] == 1
        assert trip["itineraries"][0]["duration"] == "48min"

        dir_res = await rail.get_trenord_direttrici(news_limit=1)
        assert dir_res["count"] == 1
        assert dir_res["total_direttrici"] == 1
        assert len(dir_res["direttrici"][0]["news"]) == 1
        assert dir_res["direttrici"][0]["news"][0]["title"] == "Avviso 1"

        dir_zero = await rail.get_trenord_direttrici(news_limit=0)
        assert dir_zero["direttrici"][0]["news"] == []


async def test_non_ascii_station_code_is_not_treated_as_s_code(tmp_path: Path) -> None:
    requested_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        requested_urls.append(url)
        return httpx.Response(200, json=[])

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        # Arabic-Indic digits (U+0660..U+0669) must NOT match _STATION_CODE_RE and bypass search_stations
        with pytest.raises(UpstreamError, match="No rail station found"):
            await rail.get_station_board("S\u0660\u0661\u0667\u0660\u0660")
        assert not any("/partenze/" in u for u in requested_urls)


async def test_cache_key_whitespace_and_case_normalization(tmp_path: Path) -> None:
    cerca_calls = 0
    lf_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal cerca_calls, lf_calls
        url = str(request.url)
        if url == f"{VIAGGIATRENO_BASE}/elencoStazioni/1":
            return httpx.Response(200, json=[])
        if url == TRENORD_STATIONS_URL:
            return httpx.Response(200, json=[])
        if url.startswith(f"{VIAGGIATRENO_BASE}/cercaStazione/"):
            cerca_calls += 1
            return httpx.Response(200, json=[{"id": "S08409", "nomeLungo": "ROMA TERMINI"}])
        if url.startswith(f"{LEFRECCE_BASE}/locations/search"):
            lf_calls += 1
            return httpx.Response(200, json=[{"id": 830001700, "name": "Milano Centrale"}])
        if url == f"{LEFRECCE_BASE}/ticket/solutions":
            return httpx.Response(200, json={"solutions": []})
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        res1 = await rail.search_stations("Roma   Termini")
        res2 = await rail.search_stations("  roma\ttermini ")
        assert res1["stations"][0]["station_id"] == "S08409"
        assert res2["stations"][0]["station_id"] == "S08409"
        assert cerca_calls == 1

        await rail.plan_rail_trip("Milano   Centrale", "830025001")
        await rail.plan_rail_trip("  MILANO\tcentrale ", "830025001")
        assert lf_calls == 1


async def test_delay_fields_coerce_stringified_and_reject_bool(tmp_path: Path) -> None:
    dt = datetime(2026, 12, 24, 14, 0, 0, tzinfo=ROME_TZ)
    encoded_dt = format_viaggiatreno_date(dt)
    ms = "1798066801234"

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == f"{VIAGGIATRENO_BASE}/partenze/S01700/{encoded_dt}":
            return httpx.Response(
                200,
                json=[
                    {"numeroTreno": 1001, "destinazione": "COMO", "ritardo": " 7 "},
                    {"numeroTreno": 1002, "destinazione": "LECCO", "ritardo": True},
                    {"numeroTreno": 1003, "destinazione": "LODI", "ritardo": "-2"},
                ],
            )
        if url == f"{VIAGGIATRENO_BASE}/cercaNumeroTrenoTrenoAutocomplete/1001":
            return httpx.Response(200, text=f"1001 - MILANO|1001-S01700-{ms}\n")
        if url == f"{VIAGGIATRENO_BASE}/andamentoTreno/S01700/1001/{ms}":
            return httpx.Response(
                200,
                json={
                    "numeroTreno": 1001,
                    "origine": "MILANO",
                    "destinazione": "COMO",
                    "ritardo": "5",
                    "fermate": [
                        {
                            "stazione": "MILANO",
                            "ritardoArrivo": True,
                            "ritardoPartenza": "4",
                        },
                        {
                            "stazione": "COMO",
                            "ritardoArrivo": "-1",
                            "ritardoPartenza": False,
                        },
                    ],
                },
            )
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        board = await rail.get_station_board("S01700", dt=dt)
        assert [t["delay_minutes"] for t in board["trains"]] == [7, None, -2]

        status = await rail.get_train_status("1001")
        assert status["delay_minutes"] == 5
        assert status["stops"][0]["arrival_delay"] is None
        assert status["stops"][0]["departure_delay"] == 4
        assert status["stops"][1]["arrival_delay"] == -1
        assert status["stops"][1]["departure_delay"] is None


async def test_dot_segment_rejection_and_percent_encoding(tmp_path: Path) -> None:
    dt = datetime(2026, 12, 24, 14, 0, 0, tzinfo=ROME_TZ)
    requested_urls: list[str] = []
    valid_ms = "1798066801234"

    # Direct helper checks
    for bad in (".", "..", " .. ", ""):
        with pytest.raises(ValueError, match="path segment"):
            _quote_path_segment(bad, param_name="query")
        with pytest.raises(UpstreamError, match="path segment"):
            _quote_path_segment(bad, param_name="origin_id", upstream_source="viaggiatreno")
    assert _quote_path_segment("S. Donato", param_name="query") == "S%2E%20Donato"
    assert _quote_path_segment("..", param_name="x", allow_dots=True) == "%2E%2E"

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        requested_urls.append(url)
        if url == f"{VIAGGIATRENO_BASE}/elencoStazioni/1":
            return httpx.Response(
                200,
                json=[
                    {"codiceStazione": "..", "localita": {"nomeLungo": "TRAVERSAL STATION", "id": ".."}},
                ],
            )
        if url == TRENORD_STATIONS_URL:
            return httpx.Response(200, json=[])
        if url == f"{VIAGGIATRENO_BASE}/cercaStazione/s%2E%20donato":
            return httpx.Response(200, json=[{"id": "S01800", "nomeLungo": "SAN DONATO"}])
        if url == f"{VIAGGIATRENO_BASE}/cercaNumeroTrenoTrenoAutocomplete/777":
            return httpx.Response(200, text=f"777 - BAD|777-..-{valid_ms}\n")
        if url == f"{VIAGGIATRENO_BASE}/cercaNumeroTrenoTrenoAutocomplete/778":
            return httpx.Response(200, text=f"778 - BAD|778-.-{valid_ms}\n")
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        # Caller input "." / ".." rejected with ValueError before any HTTP call
        with pytest.raises(ValueError, match="train_number"):
            await rail.get_train_status("..")
        with pytest.raises(ValueError, match="train_number"):
            await rail.get_train_status(".")
        assert requested_urls == []

        # Upstream dot-segment origin_id rejected with UpstreamError before andamentoTreno
        with pytest.raises(UpstreamError, match="origin_id"):
            await rail.get_train_status("777")
        with pytest.raises(UpstreamError, match="origin_id"):
            await rail.get_train_status("778")
        assert not any("andamentoTreno" in u for u in requested_urls)

        # Upstream dot-segment station_id rejected with UpstreamError before partenze
        with pytest.raises(UpstreamError, match="station_id"):
            await rail.get_station_board("Traversal Station", dt=dt)
        assert not any("/partenze/" in u for u in requested_urls)

        # Dots in station names are percent-encoded as %2E and fallback uses _project_station
        fallback = await rail.search_stations("S. Donato")
        assert f"{VIAGGIATRENO_BASE}/cercaStazione/s%2E%20donato" in requested_urls
        assert fallback["count"] == 1
        assert fallback["total_matched"] == 1
        assert fallback["stations"][0] == {
            "station_id": "S01800",
            "name": "SAN DONATO",
            "sources": ["viaggiatreno"],
        }


async def test_stringified_booleans_via_to_bool(tmp_path: Path) -> None:
    dt = datetime(2026, 12, 24, 14, 0, 0, tzinfo=ROME_TZ)
    encoded_dt = format_viaggiatreno_date(dt)
    ms = "1798066801234"

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == f"{VIAGGIATRENO_BASE}/partenze/S01700/{encoded_dt}":
            return httpx.Response(
                200,
                json=[
                    {
                        "numeroTreno": 1001,
                        "destinazione": "COMO",
                        "compOrarioPartenza": "14:05",
                        "circolante": "false",
                        "inStazione": "0",
                    },
                    {
                        "numeroTreno": 1002,
                        "destinazione": "LECCO",
                        "compOrarioPartenza": "14:10",
                        "circolante": "true",
                        "inStazione": "1",
                    },
                ],
            )
        if url == f"{VIAGGIATRENO_BASE}/cercaNumeroTrenoTrenoAutocomplete/1001":
            return httpx.Response(200, text=f"1001 - MILANO|1001-S01700-{ms}\n")
        if url == f"{VIAGGIATRENO_BASE}/andamentoTreno/S01700/1001/{ms}":
            return httpx.Response(
                200,
                json={
                    "numeroTreno": 1001,
                    "origine": "MILANO",
                    "destinazione": "COMO",
                    "circolante": "false",
                    "nonPartito": "0",
                    "fermate": [],
                },
            )
        if url == f"{LEFRECCE_BASE}/ticket/solutions":
            return httpx.Response(
                200,
                json={
                    "solutions": [
                        {
                            "solution": {
                                "origin": "Milano Centrale",
                                "destination": "Bergamo",
                                "price": {"amount": 6.0, "currency": "EUR", "hideAmount": "false"},
                                "nodes": [],
                            }
                        },
                        {
                            "solution": {
                                "origin": "Milano Centrale",
                                "destination": "Bergamo",
                                "price": {"amount": 7.0, "currency": "EUR", "hideAmount": "true"},
                                "nodes": [],
                            }
                        },
                    ]
                },
            )
        if url == TRENORD_DIRETTRICI_URL:
            return httpx.Response(
                200,
                json=[
                    {"nome": "D001", "descrizione": "LINEA A", "alert": "false", "severity_code": 0, "news": []},
                    {"nome": "D002", "descrizione": "LINEA B", "alert": "0", "severity_code": 0, "news": []},
                    {"nome": "D003", "descrizione": "LINEA C", "alert": "true", "severity_code": 0, "news": []},
                ],
            )
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        board = await rail.get_station_board("S01700", dt=dt)
        assert board["trains"][0]["running"] is False
        assert board["trains"][0]["at_station"] is False
        assert board["trains"][1]["running"] is True
        assert board["trains"][1]["at_station"] is True

        status = await rail.get_train_status("1001")
        assert status["running"] is False
        assert status["not_departed"] is False

        trip = await rail.plan_rail_trip(830001700, 830001529, date="2026-12-24", time="14:00")
        assert trip["itineraries"][0]["price"] == {"amount": 6.0, "currency": "EUR"}
        assert trip["itineraries"][1]["price"] is None

        all_dirs = await rail.get_trenord_direttrici(alerts_only=False)
        assert [d["alert"] for d in all_dirs["direttrici"]] == [False, False, True]
        alert_dirs = await rail.get_trenord_direttrici(alerts_only=True)
        assert [d["code"] for d in alert_dirs["direttrici"]] == ["D003"]


async def test_plan_rail_trip_integer_ids_and_validation(tmp_path: Path) -> None:
    posted_body: dict[str, Any] = {}
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        calls.append(url)
        if url == f"{LEFRECCE_BASE}/ticket/solutions":
            posted_body.update(json.loads(request.content.decode()))
            return httpx.Response(200, json={"solutions": []})
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        res = await rail.plan_rail_trip(origin=830001700, destination=830001529, date="2026-12-24", time="14:00")
        assert calls == [f"{LEFRECCE_BASE}/ticket/solutions"]
        assert posted_body["departureLocationId"] == 830001700
        assert posted_body["arrivalLocationId"] == 830001529
        assert res["origin"] == {"id": 830001700, "name": "830001700"}
        assert res["destination"] == {"id": 830001529, "name": "830001529"}

        for bad_endpoint in (True, False, 0, -10, "0", "   ", None, 1.5):
            with pytest.raises(ValueError, match="origin"):
                await rail.plan_rail_trip(bad_endpoint, 830001529)  # type: ignore[arg-type]
            with pytest.raises(ValueError, match="destination"):
                await rail.plan_rail_trip(830001700, bad_endpoint)  # type: ignore[arg-type]
        assert len(calls) == 1


async def test_get_station_board_default_dt_hits_20s_cache(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = 0
    timestamps = iter(
        [
            datetime(2026, 12, 24, 14, 5, 11, 123456, tzinfo=ROME_TZ),
            datetime(2026, 12, 24, 14, 5, 29, 987654, tzinfo=ROME_TZ),
        ]
    )
    monkeypatch.setattr("tpl_lombardia_mcp.rail.rome_now", lambda: next(timestamps))

    expected_dt = format_viaggiatreno_date(datetime(2026, 12, 24, 14, 5, 0, tzinfo=ROME_TZ))

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        assert str(request.url) == f"{VIAGGIATRENO_BASE}/partenze/S01700/{expected_dt}"
        return httpx.Response(200, json=[])

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        res1 = await rail.get_station_board("S01700")
        res2 = await rail.get_station_board("S01700")
        assert calls == 1
        assert res1["queried_at"] == "2026-12-24T14:05:00+01:00"
        assert res2["queried_at"] == "2026-12-24T14:05:00+01:00"


async def test_non_str_inputs_and_empty_query_validation(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError(f"Should not have made HTTP call to {request.url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        for blank in ("", "   \t  "):
            with pytest.raises(ValueError, match="query must not be empty"):
                await rail.search_stations(blank)

        for bad in (123, None, ["Milano"]):
            with pytest.raises(ValueError, match="query"):
                await rail.search_stations(bad)  # type: ignore[arg-type]
            with pytest.raises(ValueError, match="station"):
                await rail.get_station_board(bad)  # type: ignore[arg-type]
            with pytest.raises(ValueError, match="board_type"):
                await rail.get_station_board("S01700", board_type=bad)  # type: ignore[arg-type]

        with pytest.raises(ValueError, match="origin_station_id"):
            await rail.get_train_status("2229", origin_station_id=123)  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="query"):
            await rail.get_trenord_direttrici(query=123)  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="dt"):
            await rail.get_station_board("S01700", dt="2026-12-24")  # type: ignore[arg-type]


async def test_upstream_error_branches_andamento_solutions_direttrici(tmp_path: Path) -> None:
    ms = "1798066801234"
    andamento_mode = "403"
    direttrici_mode = "non_list"

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == f"{VIAGGIATRENO_BASE}/cercaNumeroTrenoTrenoAutocomplete/2229":
            return httpx.Response(200, text=f"2229 - MILANO|2229-S01700-{ms}\n")
        if url == f"{VIAGGIATRENO_BASE}/andamentoTreno/S01700/2229/{ms}":
            if andamento_mode == "403":
                return httpx.Response(403, text="Forbidden")
            if andamento_mode == "non_dict":
                return httpx.Response(200, json=["not", "an", "object"])
            return httpx.Response(
                200,
                json={
                    "numeroTreno": 2229,
                    "origine": "MILANO",
                    "destinazione": "BERGAMO",
                    "stazioneUltimoRilevamento": "--",
                    "fermate": [],
                },
            )
        if url == f"{LEFRECCE_BASE}/ticket/solutions":
            return httpx.Response(200, json=["not-a-dict"])
        if url == TRENORD_DIRETTRICI_URL:
            if direttrici_mode == "non_list":
                return httpx.Response(200, json={"error": "bad"})
            return httpx.Response(
                200,
                json=[
                    {
                        "nome": "D001",
                        "descrizione": "MILANO-BERGAMO",
                        "alert": True,
                        "severity_code": 1,
                        "news": [{"title": f"N{i}", "description": f"D{i}"} for i in range(25)],
                    }
                ],
            )
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        # 1) andamentoTreno 403 includes Akamai hint
        with pytest.raises(UpstreamError) as exc_403:
            await rail.get_train_status("2229")
        assert exc_403.value.status_code == 403
        assert exc_403.value.hint is not None
        assert "Akamai" in exc_403.value.hint

        # 2) andamentoTreno non-dict payload raises UpstreamError
        andamento_mode = "non_dict"
        with pytest.raises(UpstreamError, match="non-object"):
            await rail.get_train_status("2229")

        # 3) "--" last sighting sentinel maps to None
        andamento_mode = "sentinel"
        # Use fresh cache key by clearing http cache for andamentoTreno
        rail._http.cache.clear()
        status = await rail.get_train_status("2229")
        assert status["last_sighting_station"] is None

        # 4) Non-dict /ticket/solutions raises UpstreamError
        with pytest.raises(UpstreamError, match="non-object"):
            await rail.plan_rail_trip(830001700, 830001529)

        # 5) Non-list direttrici raises UpstreamError and does not poison cache; news_limit caps at 20
        with pytest.raises(UpstreamError, match="non-list"):
            await rail.get_trenord_direttrici()
        direttrici_mode = "valid"
        dirs = await rail.get_trenord_direttrici(news_limit=99)
        assert len(dirs["direttrici"][0]["news"]) == 20


async def test_get_station_board_date_without_time_truncates_seconds_and_hits_cache(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = 0
    timestamps = iter(
        [
            datetime(2026, 12, 24, 14, 5, 11, 123456, tzinfo=ROME_TZ),
            datetime(2026, 12, 24, 14, 5, 47, 654321, tzinfo=ROME_TZ),
        ]
    )
    monkeypatch.setattr("tpl_lombardia_mcp.rail.rome_now", lambda: next(timestamps))

    expected_dt = format_viaggiatreno_date(datetime(2026, 12, 25, 14, 5, 0, tzinfo=ROME_TZ))

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        assert str(request.url) == f"{VIAGGIATRENO_BASE}/partenze/S01700/{expected_dt}"
        return httpx.Response(200, json=[])

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        res1 = await rail.get_station_board("S01700", date="2026-12-25", time=None)
        res2 = await rail.get_station_board("S01700", date="2026-12-25", time=None)
        assert calls == 1
        assert res1["queried_at"] == "2026-12-25T14:05:00+01:00"
        assert res2["queried_at"] == "2026-12-25T14:05:00+01:00"

        dt_arg = datetime(2026, 12, 25, 14, 5, 0, tzinfo=ROME_TZ)
        with pytest.raises(ValueError, match="Pass either dt or date/time, not both"):
            await rail.get_station_board("S01700", date="2026-12-25", dt=dt_arg)
        with pytest.raises(ValueError, match="Pass either dt or date/time, not both"):
            await rail.get_station_board("S01700", time="14:05", dt=dt_arg)


async def test_search_stations_total_matched_when_truncated_by_limit(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == f"{VIAGGIATRENO_BASE}/elencoStazioni/1":
            return httpx.Response(
                200,
                json=[
                    {"codiceStazione": "S01700", "localita": {"nomeLungo": "MILANO CENTRALE", "id": "S01700"}},
                    {"codiceStazione": "S01645", "localita": {"nomeLungo": "MILANO PORTA GARIBALDI", "id": "S01645"}},
                    {"codiceStazione": "S01066", "localita": {"nomeLungo": "MILANO CADORNA", "id": "S01066"}},
                ],
            )
        if url == TRENORD_STATIONS_URL:
            return httpx.Response(200, json=[])
        if url == f"{VIAGGIATRENO_BASE}/cercaStazione/roma":
            return httpx.Response(
                200,
                json=[
                    {"id": "S08409", "nomeLungo": "ROMA TERMINI"},
                    {"id": "S08217", "nomeLungo": "ROMA TIBURTINA"},
                    {"id": "S08406", "nomeLungo": "ROMA OSTIENSE"},
                ],
            )
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        local = await rail.search_stations("Milano", limit=2)
        assert local["count"] == 2
        assert local["total_matched"] == 3

        fallback = await rail.search_stations("Roma", limit=1)
        assert fallback["count"] == 1
        assert fallback["total_matched"] == 3


async def test_plan_rail_trip_adults_upper_bound_and_train_status_non_positive_strings(
    tmp_path: Path,
) -> None:
    posted_adults: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == f"{LEFRECCE_BASE}/ticket/solutions":
            posted_adults.append(json.loads(request.content.decode())["adults"])
            return httpx.Response(200, json={"solutions": []})
        raise AssertionError(f"Unexpected URL: {request.url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        with pytest.raises(ValueError, match="adults must be between 1 and 20"):
            await rail.plan_rail_trip(830001700, 830001529, adults=21)
        with pytest.raises(ValueError, match="train_number"):
            await rail.get_train_status("0")
        with pytest.raises(ValueError, match="train_number"):
            await rail.get_train_status("-5")

        res = await rail.plan_rail_trip(830001700, 830001529, adults=20)
        assert res["count"] == 0
        assert posted_adults == [20]


async def test_rail_cache_immutability_across_direttrici_lefrecce_and_fallback(tmp_path: Path) -> None:
    direttrici_calls = 0
    lefrecce_calls = 0
    cerca_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal direttrici_calls, lefrecce_calls, cerca_calls
        url = str(request.url)
        if url == TRENORD_DIRETTRICI_URL:
            direttrici_calls += 1
            return httpx.Response(
                200,
                json=[
                    {
                        "nome": "D034",
                        "descrizione": "MILANO-VARESE",
                        "alert": True,
                        "severity_code": 2,
                        "news": [{"title": "Original", "description": "Details"}],
                    }
                ],
            )
        if url.startswith(f"{LEFRECCE_BASE}/locations/search"):
            lefrecce_calls += 1
            return httpx.Response(200, json=[{"id": 830001700, "name": "Milano Centrale"}])
        if url == f"{VIAGGIATRENO_BASE}/elencoStazioni/1":
            return httpx.Response(200, json=[])
        if url == TRENORD_STATIONS_URL:
            return httpx.Response(200, json=[])
        if url == f"{VIAGGIATRENO_BASE}/cercaStazione/roma":
            cerca_calls += 1
            return httpx.Response(200, json=[{"id": "S08409", "nomeLungo": "ROMA TERMINI"}])
        raise AssertionError(f"Unexpected URL: {url}")

    rail, _, async_client = _make_rail_client(tmp_path, handler)
    async with async_client:
        d1 = await rail.get_trenord_direttrici()
        d1["direttrici"][0]["name"] = "MUTATED"
        d1["direttrici"][0]["news"].clear()
        d2 = await rail.get_trenord_direttrici()
        assert direttrici_calls == 1
        assert d2["direttrici"][0]["name"] == "MILANO-VARESE"
        assert len(d2["direttrici"][0]["news"]) == 1

        loc1 = await rail._resolve_lefrecce_location("Milano Centrale")
        loc1["name"] = "MUTATED"
        loc1["id"] = -1
        loc2 = await rail._resolve_lefrecce_location("Milano Centrale")
        assert lefrecce_calls == 1
        assert loc2 == {"id": 830001700, "name": "Milano Centrale"}

        fb1 = await rail.search_stations("Roma")
        fb1["stations"][0]["name"] = "MUTATED"
        fb2 = await rail.search_stations("Roma")
        assert cerca_calls == 1
        assert fb2["stations"][0]["name"] == "ROMA TERMINI"
