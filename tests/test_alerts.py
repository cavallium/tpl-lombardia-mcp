"""Unit tests for alerts.py (HTML/RSS parsing, ATM, Autoguidovie, Navigazione Laghi, unified aggregator)."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import httpx
import pytest

from tpl_lombardia_mcp.alerts import (
    AUTOGUIDOVIE_RSS_FEEDS,
    AlertsClient,
    parse_atm_metro_status,
    parse_rss,
    strip_html,
)
from tpl_lombardia_mcp.config import Config
from tpl_lombardia_mcp.http_client import HttpClient, UpstreamError


def _make_config(tmp_path: Path) -> Config:
    return Config(cache_dir=tmp_path / "cache", http_timeout=5.0)


class TestHtmlAndRssParsers:
    def test_strip_html_skips_script_style_and_unescapes(self) -> None:
        raw = (
            "<style>.x { color: red; }</style>"
            "<p>Avviso &amp; <b>deviazione</b> linea 1.</p>"
            "<script>alert('xss'); var x = 1 < 2;</script>"
            "<ul><li>Fermata A<br/>chiusa</li><li>Fermata B &egrave; attiva</li></ul>"
        )
        cleaned = strip_html(raw)
        assert "color: red" not in cleaned
        assert "alert('xss')" not in cleaned
        assert "Avviso & deviazione linea 1." in cleaned
        assert "Fermata A" in cleaned
        assert "Fermata B è attiva" in cleaned

    def test_parse_atm_metro_status_exact_and_prefixed_ids_with_fallback(self) -> None:
        html_doc = """
        <html><body>
          <script>var M1_Stato = "fake";</script>
          <span id="M1_Stato" class="StatusLinee_StatoScritta"> Regolare </span>
          <span id="ctl00_PlaceHolderMain_M2_Stato">Rallentamenti tra Loreto e Caiazzo</span>
          <div id="M3_Stato"><span>Regolare</span></div>
          <span id="M4_Stato">   </span>
        </body></html>
        """
        status = parse_atm_metro_status(html_doc)
        assert status == {
            "M1": "Regolare",
            "M2": "Rallentamenti tra Loreto e Caiazzo",
            "M3": "Regolare",
            "M4": "unknown",
            "M5": "unknown",
        }

    def test_parse_atm_metro_status_self_closing_void_tags_and_duplicates(self) -> None:
        html_doc = """
        <html><body>
          <div id="M1_Stato"><img src="x"/>Regolare</div>
          <div id="ctl00_Mobile_M1_Stato">Regolare duplicato</div>
          <div id="M2_Stato">Servizio<br/>regolare</div>
          <div id="M3_Stato"><img src="icon.png"></img>Rallentamenti</div>
          <span id="M4_Stato">   </span>
          <span id="ctl00_Mobile_M4_Stato">Regolare</span>
          <div id="M5_Stato"/><span>Not M5 text</span>
        </body></html>
        """
        status = parse_atm_metro_status(html_doc)
        assert status == {
            "M1": "Regolare",
            "M2": "Servizio regolare",
            "M3": "Rallentamenti",
            "M4": "Regolare",
            "M5": "unknown",
        }

    def test_parse_rss_with_custom_linea_tags_and_parse_error(self) -> None:
        xml_doc = """<?xml version="1.0" encoding="UTF-8"?>
        <rss version="2.0"><channel>
          <title>Autoguidovie</title>
          <item>
            <title>Deviazione &amp; chiusura via Roma</title>
            <description>&lt;p&gt;Linea deviata.&lt;/p&gt;&lt;script&gt;bad()&lt;/script&gt;</description>
            <link>https://cremona.autoguidovie.it/avviso/1</link>
            <pubDate>Thu, 24 Dec 2026 09:00:00 +0100</pubDate>
            <linea>K201</linea>
            <linea>K202</linea>
          </item>
          <item>
            <title>Secondo avviso</title>
            <description>Dettaglio</description>
            <link>https://cremona.autoguidovie.it/avviso/2</link>
          </item>
        </channel></rss>
        """
        items = parse_rss(xml_doc, source="autoguidovie:cremona", limit=1, include_lines=True)
        assert len(items) == 1
        assert items[0]["title"] == "Deviazione & chiusura via Roma"
        assert items[0]["description"] == "Linea deviata."
        assert "bad()" not in items[0]["description"]
        assert items[0]["lines"] == ["K201", "K202"]
        assert items[0]["pub_date"] == "Thu, 24 Dec 2026 09:00:00 +0100"

        with pytest.raises(UpstreamError) as exc_info:
            parse_rss("<rss><broken>", source="atm:rss")
        assert exc_info.value.source == "atm:rss"


class TestAlertsClient:
    async def test_get_atm_status_full_and_partial_failure(self, tmp_path: Path) -> None:
        fail_rss = [False]

        def handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            if url == "https://alert.atm.it/it":
                return httpx.Response(
                    200,
                    json={
                        "id": 42,
                        "alert_title": "Orario festivo",
                        "alert_text": "<p>Servizio ridotto &amp; metro fino alle 23.</p><style>p{}</style>",
                    },
                )
            if url == "https://www.atm.it/it/Pagine/default.aspx":
                return httpx.Response(
                    200,
                    text=(
                        '<span id="M1_Stato">Regolare</span>'
                        '<span id="M2_Stato">Regolare</span>'
                        '<span id="M3_Stato">Regolare</span>'
                        '<span id="M4_Stato">Regolare</span>'
                        '<span id="M5_Stato">Chiusa tratta</span>'
                    ),
                )
            if "PublishingRSS.aspx" in url:
                if fail_rss[0]:
                    return httpx.Response(500)
                return httpx.Response(
                    200,
                    text=(
                        "<rss><channel><item>"
                        "<title>Tram 1 deviato</title>"
                        "<description>&lt;p&gt;Lavori in corso&lt;/p&gt;</description>"
                        "<link>https://www.atm.it/news/1</link>"
                        "<pubDate>Thu, 24 Dec 2026 08:00:00 +0100</pubDate>"
                        "</item></channel></rss>"
                    ),
                )
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = AlertsClient(HttpClient(_make_config(tmp_path), client=raw))
            res = await client.get_atm_status(lang="it", limit=5)
            assert res["metro_status"]["M1"] == "Regolare"
            assert res["metro_status"]["M5"] == "Chiusa tratta"
            assert res["service_alert"]["alert_title"] == "Orario festivo"
            assert res["service_alert"]["alert_text"] == "Servizio ridotto & metro fino alle 23."
            assert len(res["infomobility_news"]) == 1
            assert res["errors"] == []

            # Invalid language raises UpstreamError
            with pytest.raises(UpstreamError):
                await client.get_atm_status(lang="fr")

        # Test partial failure (RSS returns 500, alert & metro still succeed)
        fail_rss[0] = True
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = AlertsClient(HttpClient(_make_config(tmp_path), client=raw))
            res_partial = await client.get_atm_status(lang="it")
            assert res_partial["metro_status"]["M1"] == "Regolare"
            assert res_partial["service_alert"]["id"] == 42
            assert res_partial["infomobility_news"] == []
            assert len(res_partial["errors"]) == 1
            assert res_partial["errors"][0]["source"] == "atm:rss"

    async def test_get_autoguidovie_alerts_partial_failure_and_area_filter(
        self, tmp_path: Path
    ) -> None:
        assert len(AUTOGUIDOVIE_RSS_FEEDS) == 6

        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.host == "cremona.autoguidovie.it":
                return httpx.Response(
                    200,
                    text=(
                        "<rss><channel><item>"
                        "<title>Sciopero Cremona</title>"
                        "<description>Dettagli</description>"
                        "<link>https://cremona.autoguidovie.it/1</link>"
                        "<linea>K301</linea>"
                        "</item></channel></rss>"
                    ),
                )
            if request.url.host == "crema.autoguidovie.it":
                return httpx.Response(502)
            return httpx.Response(200, text="<rss><channel></channel></rss>")

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = AlertsClient(HttpClient(_make_config(tmp_path), client=raw))
            res = await client.get_autoguidovie_alerts(areas=["cremona", "crema"], limit=10)
            assert len(res["alerts"]) == 1
            assert res["alerts"][0]["area"] == "cremona"
            assert res["alerts"][0]["lines"] == ["K301"]
            assert len(res["errors"]) == 1
            assert res["errors"][0]["source"] == "autoguidovie:crema"

            with pytest.raises(UpstreamError):
                await client.get_autoguidovie_alerts(areas=["bergamo"])

    async def test_get_autoguidovie_alerts_multi_area_date_sort_and_round_robin(
        self, tmp_path: Path
    ) -> None:
        cremona_items = "".join(
            f"<item><title>Cremona {day}</title><description>D</description>"
            f"<link>https://cremona.autoguidovie.it/{day}</link>"
            f"<pubDate>Thu, {day:02d} Dec 2026 08:00:00 +0100</pubDate></item>"
            for day in range(19, 9, -1)
        )
        milanosudest_items = (
            "<item><title>MISE Newer</title><description>D</description>"
            "<link>https://milanosudest.autoguidovie.it/1</link>"
            "<pubDate>Thu, 24 Dec 2026 10:00:00 +0100</pubDate></item>"
            "<item><title>MISE Mid</title><description>D</description>"
            "<link>https://milanosudest.autoguidovie.it/2</link>"
            "<pubDate>Wed, 23 Dec 2026 10:00:00 +0100</pubDate></item>"
        )
        # 09:30 +0000 == 10:30 +0100 -> newer than MISE 10:00 +0100 after UTC normalization
        monzabrianza_items = (
            "<item><title>MB Newest UTC</title><description>D</description>"
            "<link>https://monzabrianza.autoguidovie.it/1</link>"
            "<pubDate>Thu, 24 Dec 2026 09:30:00 +0000</pubDate></item>"
            "<item><title>MB Older</title><description>D</description>"
            "<link>https://monzabrianza.autoguidovie.it/2</link>"
            "<pubDate>Tue, 22 Dec 2026 10:00:00 +0100</pubDate></item>"
        )

        def handler(request: httpx.Request) -> httpx.Response:
            host = request.url.host
            if host == "cremona.autoguidovie.it":
                return httpx.Response(200, text=f"<rss><channel>{cremona_items}</channel></rss>")
            if host == "milanosudest.autoguidovie.it":
                return httpx.Response(200, text=f"<rss><channel>{milanosudest_items}</channel></rss>")
            if host == "monzabrianza.autoguidovie.it":
                return httpx.Response(200, text=f"<rss><channel>{monzabrianza_items}</channel></rss>")
            return httpx.Response(200, text="<rss><channel></channel></rss>")

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = AlertsClient(HttpClient(_make_config(tmp_path), client=raw))
            res = await client.get_autoguidovie_alerts(limit=5)
            assert res["total_matched"] == 9  # 5 parsed from cremona + 2 mise + 2 mb
            assert [a["title"] for a in res["alerts"]] == [
                "MB Newest UTC",
                "MISE Newer",
                "MISE Mid",
                "MB Older",
                "Cremona 19",
            ]
            assert [a["area"] for a in res["alerts"]] == [
                "monzabrianza",
                "milanosudest",
                "milanosudest",
                "monzabrianza",
                "cremona",
            ]

        # Also verify round-robin interleaving for unparseable/tied dates and dated-before-undated
        def undated_handler(request: httpx.Request) -> httpx.Response:
            host = request.url.host
            if host == "cremona.autoguidovie.it":
                items = "".join(
                    f"<item><title>CR-{i}</title><description>D</description></item>"
                    for i in range(4)
                )
                return httpx.Response(200, text=f"<rss><channel>{items}</channel></rss>")
            if host == "milanosudest.autoguidovie.it":
                items = (
                    "<item><title>MISE-0</title><description>D</description>"
                    "<pubDate>not-a-date</pubDate></item>"
                    "<item><title>MISE-1</title><description>D</description></item>"
                )
                return httpx.Response(200, text=f"<rss><channel>{items}</channel></rss>")
            if host == "monzabrianza.autoguidovie.it":
                items = (
                    "<item><title>MB-DATED</title><description>D</description>"
                    "<pubDate>Thu, 24 Dec 2026 07:00:00 +0100</pubDate></item>"
                    "<item><title>MB-0</title><description>D</description></item>"
                )
                return httpx.Response(200, text=f"<rss><channel>{items}</channel></rss>")
            return httpx.Response(200, text="<rss><channel></channel></rss>")

        async with httpx.AsyncClient(transport=httpx.MockTransport(undated_handler)) as raw:
            client = AlertsClient(HttpClient(_make_config(tmp_path / "rr"), client=raw))
            res_rr = await client.get_autoguidovie_alerts(
                areas=["cremona", "milanosudest", "monzabrianza"], limit=5
            )
            assert [a["title"] for a in res_rr["alerts"]] == [
                "MB-DATED",
                "CR-0",
                "MISE-0",
                "MB-0",
                "CR-1",
            ]

    async def test_get_navigazione_laghi_alerts(self, tmp_path: Path) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/wp-json/wp/v2/avvisi"
            assert request.url.params["per_page"] == "5"
            return httpx.Response(
                200,
                json=[
                    {
                        "id": 901,
                        "date": "2026-12-24T08:00:00",
                        "link": "https://www.navigazionelaghi.it/avvisi/nebbia-como",
                        "title": {"rendered": "Lago di Como &#8211; Nebbia"},
                        "excerpt": {"rendered": "<p>Corse sospese temporaneamente.</p>"},
                        "content": {
                            "rendered": "<div>Corse sospese.<script>x()</script></div>"
                        },
                    }
                ],
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = AlertsClient(HttpClient(_make_config(tmp_path), client=raw))
            res = await client.get_navigazione_laghi_alerts(limit=5)
            assert res["source"] == "navigazione_laghi"
            assert len(res["alerts"]) == 1
            alert = res["alerts"][0]
            assert alert["id"] == 901
            assert "–" in alert["title"]
            assert alert["excerpt"] == "Corse sospese temporaneamente."
            assert alert["content"] == "Corse sospese."

    async def test_get_navigazione_laghi_alerts_caps_per_page_at_100(self, tmp_path: Path) -> None:
        seen_per_page: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen_per_page.append(request.url.params["per_page"])
            return httpx.Response(200, json=[])

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = AlertsClient(HttpClient(_make_config(tmp_path), client=raw))
            await client.get_navigazione_laghi_alerts(limit=500)
            await client.get_navigazione_laghi_alerts(limit=0)
            assert seen_per_page == ["100", "1"]

    async def test_alerts_gather_reraises_cancelled_error(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(lambda r: httpx.Response(200, json=[]))
        ) as raw:
            http = HttpClient(_make_config(tmp_path), client=raw)
            client = AlertsClient(http)

            async def raise_cancel(*args: Any, **kwargs: Any) -> Any:
                raise asyncio.CancelledError()

            monkeypatch.setattr(http, "get_text", raise_cancel)

            with pytest.raises(asyncio.CancelledError):
                await client.get_atm_status()

            with pytest.raises(asyncio.CancelledError):
                await client.get_autoguidovie_alerts(areas=["cremona"])

            async def cancelled_trenord(**kwargs: Any) -> dict[str, Any]:
                raise asyncio.CancelledError()

            client_di = AlertsClient(http, get_trenord_alerts=cancelled_trenord)
            with pytest.raises(asyncio.CancelledError):
                await client_di.get_lombardia_alerts(sources=["trenord"])

    async def test_get_lombardia_alerts_di_and_concurrent_aggregation(
        self, tmp_path: Path
    ) -> None:
        trenord_kwargs: dict[str, Any] = {}
        muoversi_kwargs: dict[str, Any] = {}

        async def fake_trenord(**kwargs: Any) -> dict[str, Any]:
            trenord_kwargs.update(kwargs)
            return {"direttrici": [{"code": "D01", "status": "alert"}]}

        async def fake_muoversi(**kwargs: Any) -> dict[str, Any]:
            muoversi_kwargs.update(kwargs)
            return {"notices": [{"title": "Avviso Regione Lombardia"}]}

        def handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            if url == "https://alert.atm.it/en":
                return httpx.Response(200, json={"id": 1, "alert_title": "Holiday", "alert_text": "OK"})
            if "default.aspx" in url:
                return httpx.Response(200, text='<span id="M1_Stato">Regolare</span>')
            if "PublishingRSS.aspx" in url:
                return httpx.Response(200, text="<rss><channel></channel></rss>")
            if "autoguidovie.it/rss" in url:
                return httpx.Response(200, text="<rss><channel></channel></rss>")
            if "navigazionelaghi.it" in url:
                return httpx.Response(503)
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = AlertsClient(
                HttpClient(_make_config(tmp_path), client=raw),
                get_trenord_alerts=fake_trenord,
                get_muoversi_notices=fake_muoversi,
            )
            res = await client.get_lombardia_alerts(lang="en", limit_per_source=7)

            assert set(res["sources_requested"]) == {
                "atm",
                "trenord",
                "autoguidovie",
                "navigazione_laghi",
                "muoversi",
            }
            assert trenord_kwargs == {"alerts_only": True, "news_limit": 3}
            assert muoversi_kwargs == {"limit": 7}
            assert res["results"]["trenord"]["direttrici"][0]["code"] == "D01"
            assert res["results"]["muoversi"]["notices"][0]["title"] == "Avviso Regione Lombardia"
            assert res["results"]["atm"]["metro_status"]["M1"] == "Regolare"
            assert "navigazione_laghi" not in res["results"]
            assert any(e["source"] == "navigazione_laghi" for e in res["errors"])

            # Invalid source raises UpstreamError
            with pytest.raises(UpstreamError):
                await client.get_lombardia_alerts(sources=["invalid_source"])

    async def test_get_lombardia_alerts_caps_trenord_direttrici_by_limit_per_source(
        self, tmp_path: Path
    ) -> None:
        async def fake_trenord(**kwargs: Any) -> dict[str, Any]:
            return {
                "source": "trenord",
                "count": 5,
                "total_direttrici": 42,
                "direttrici": [{"code": f"D0{i}", "alert": True} for i in range(1, 6)],
            }

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(lambda r: httpx.Response(200))
        ) as raw:
            client = AlertsClient(
                HttpClient(_make_config(tmp_path), client=raw),
                get_trenord_alerts=fake_trenord,
            )
            res = await client.get_lombardia_alerts(sources=["trenord"], limit_per_source=2)
            tn = res["results"]["trenord"]
            assert tn["count"] == 2
            assert tn["total_alerted_direttrici"] == 5
            assert tn["total_direttrici"] == 42
            assert [d["code"] for d in tn["direttrici"]] == ["D01", "D02"]

    async def test_get_lombardia_alerts_without_di_providers(self, tmp_path: Path) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            if "alert.atm.it" in url:
                return httpx.Response(500)
            if "default.aspx" in url:
                return httpx.Response(500)
            if "PublishingRSS.aspx" in url:
                return httpx.Response(500)
            if "autoguidovie.it/rss" in url:
                return httpx.Response(200, text="<rss><broken>")
            if "navigazionelaghi.it" in url:
                return httpx.Response(200, json={"unexpected": "dict"})
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = AlertsClient(HttpClient(_make_config(tmp_path), client=raw))
            # Default omits unconfigured trenord/muoversi
            res = await client.get_lombardia_alerts()
            assert res["sources_requested"] == ["atm", "autoguidovie", "navigazione_laghi"]
            assert res["results"]["atm"]["metro_status"] == {
                "M1": "unknown",
                "M2": "unknown",
                "M3": "unknown",
                "M4": "unknown",
                "M5": "unknown",
            }
            assert len(res["results"]["atm"]["errors"]) == 3
            assert len(res["results"]["autoguidovie"]["errors"]) == 6
            assert any(e["source"] == "navigazione_laghi" for e in res["errors"])

            # Explicitly requesting unconfigured DI sources logs structured errors without crashing
            res_explicit = await client.get_lombardia_alerts(sources=["trenord", "muoversi"])
            assert res_explicit["results"] == {}
            assert {e["source"] for e in res_explicit["errors"]} == {"trenord", "muoversi"}
