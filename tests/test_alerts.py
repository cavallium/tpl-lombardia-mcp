"""Unit tests for alerts.py (HTML/RSS parsing, ATM, Autoguidovie, Navigazione Laghi, unified aggregator)."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import httpx
import pytest

from tpl_lombardia_mcp.alerts import (
    ATM_HOME_URL,
    ATM_HOME_URL_EN,
    AUTOGUIDOVIE_RSS_FEEDS,
    AlertsClient,
    _parse_rss_pub_date,
    parse_atm_metro_status,
    parse_rss,
    strip_html,
)
from tpl_lombardia_mcp.config import Config
from tpl_lombardia_mcp.http_client import HttpClient, UpstreamError


def _make_config(tmp_path: Path) -> Config:
    return Config(cache_dir=tmp_path / "cache", http_timeout=5.0)


class TestHtmlAndRssParsers:
    def test_strip_html_skips_script_style_table_cells_and_avoids_double_unescape(self) -> None:
        raw = (
            "<style>.x { color: red; }</style>"
            "<h1>Avviso</h1><p>Testo &amp; <b>deviazione</b> linea 1 &amp;lt;tag&amp;gt;.</p>"
            "<script>alert('xss'); var x = 1 < 2;</script>"
            "<table><tr><th>Linea</th><th>Stato</th></tr><tr><td>K201</td><td>Deviata</td></tr></table>"
            "<ul><li>Fermata A<br/>chiusa</li><li>Fermata B &egrave; attiva</li></ul>"
        )
        cleaned = strip_html(raw)
        assert "color: red" not in cleaned
        assert "alert('xss')" not in cleaned
        assert "Avviso Testo & deviazione linea 1 &lt;tag&gt;." in cleaned
        assert "<tag>" not in cleaned
        assert "Linea Stato K201 Deviata" in cleaned
        assert "Fermata A chiusa" in cleaned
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

    def test_parse_atm_metro_status_unclosed_tags_stray_endtag_and_no_double_unescape(
        self,
    ) -> None:
        html_doc = """
        <html><body>
          <div id="M1_Stato"><p>Regolare</div>
          <div id="M2_Stato"><ul><li>Rallentamenti</div>
          <span id="M3_Stato">Servizio</b> regolare</span>
          <span id="M4_Stato">A &amp;lt; B</span>
          <table><tr><td id="M5_Stato">Chiusa<tr><td>Altro</td></tr></table>
        </body></html>
        """
        status = parse_atm_metro_status(html_doc)
        assert status == {
            "M1": "Regolare",
            "M2": "Rallentamenti",
            "M3": "Servizio regolare",
            "M4": "A &lt; B",
            "M5": "Chiusa",
        }

    def test_parse_atm_metro_status_live_m5_unclosed_span_stops_at_td_boundary(self) -> None:
        html_doc = (
            '<table><tr><td><span id="ctl00_M1_Stato">Regolare</span></td>'
            '<td><span id="ctl00_M5_Stato">Regolare\r\n</td>'
            "<td>Link di fine pagina P.IVA 12883390150</td></tr></table>"
        )
        status = parse_atm_metro_status(html_doc)
        assert status["M1"] == "Regolare"
        assert status["M5"] == "Regolare"

    def test_parse_atm_metro_status_html5_omitted_td_different_line_and_block_spacing(self) -> None:
        html_doc = (
            '<table><tr><td><span id="ctl00_M1_Stato">Regolare'
            '<td><span id="ctl00_M2_Stato">Rallentamenti</td></tr></table>'
            '<span id="M3_Stato">Chiusa<span id="M4_Stato">Servizio regolare</span>'
            '<div id="M5_Stato"><p>Linea M5</p><div>Good service</div></div>'
        )
        status = parse_atm_metro_status(html_doc)
        assert status == {
            "M1": "Regolare",
            "M2": "Rallentamenti",
            "M3": "Chiusa",
            "M4": "Servizio regolare",
            "M5": "Linea M5 Good service",
        }

    def test_parse_atm_metro_status_nested_table_inside_div(self) -> None:
        html_doc = '<div id="M1_Stato"><table><tr><td>Servizio</td><td>regolare</td></tr></table></div>'
        status = parse_atm_metro_status(html_doc)
        assert status["M1"] == "Servizio regolare"

    def test_parse_atm_metro_status_void_input_with_other_line_id_does_not_terminate_active(self) -> None:
        html_doc = (
            '<div id="M1_Stato">'
            '<input id="ctl00_M2_Stato" type="hidden" value="ignored">'
            "Regolare"
            "</div>"
            '<span id="M2_Stato">Rallentamenti</span>'
        )
        status = parse_atm_metro_status(html_doc)
        assert status["M1"] == "Regolare"
        assert status["M2"] == "Rallentamenti"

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

    def test_parse_rss_inline_xhtml_cdata_and_namespaces(self) -> None:
        xml_doc = """<?xml version="1.0" encoding="UTF-8"?>
        <rss version="2.0" xmlns:dc="http://purl.org/dc/elements/1.1/" xmlns:ag="https://autoguidovie.it/ns">
          <channel>
            <item>
              <title><b>Avviso</b> urgente</title>
              <description><p>Prima riga</p><table><tr><td>Col A</td><td>Col B</td></tr></table></description>
              <link>https://example.it/1</link>
              <dc:date>2026-12-24T10:30:00Z</dc:date>
              <ag:linea>Z201</ag:linea>
            </item>
            <item>
              <title><![CDATA[CDATA &amp;lt;ok&amp;gt;]]></title>
              <description><![CDATA[<p>Testo &amp; info</p><script>x()</script>]]></description>
              <link>https://example.it/2</link>
              <published>2026-12-24T09:00:00+01:00</published>
            </item>
          </channel>
        </rss>
        """
        items = parse_rss(xml_doc, source="test:rss", limit=None)
        assert len(items) == 2
        assert items[0]["title"] == "Avviso urgente"
        assert items[0]["description"] == "Prima riga Col A Col B"
        assert items[0]["pub_date"] == "2026-12-24T10:30:00Z"
        assert items[0]["lines"] == ["Z201"]

        assert items[1]["title"] == "CDATA &lt;ok&gt;"
        assert items[1]["description"] == "Testo & info"
        assert items[1]["pub_date"] == "2026-12-24T09:00:00+01:00"

    def test_parse_rss_rejects_doctype_entity_and_xhtml_and_supports_atom(self) -> None:
        # 1. Reject <!DOCTYPE and <!ENTITY (case-insensitive)
        for bad_xml in (
            '<?xml version="1.0"?><!DOCTYPE rss [<!ENTITY x "y">]><rss><channel></channel></rss>',
            '<?xml version="1.0"?><!doctype rss><rss><channel></channel></rss>',
            '<?xml version="1.0"?><!entity x "y"><rss><channel></channel></rss>',
        ):
            with pytest.raises(UpstreamError, match="DOCTYPE or ENTITY") as exc_info:
                parse_rss(bad_xml, source="test:rss")
            assert exc_info.value.source == "test:rss"

        # 2. Reject XHTML error page root element
        xhtml_err = '<?xml version="1.0"?><html xmlns="http://www.w3.org/1999/xhtml"><body>503 Error</body></html>'
        with pytest.raises(UpstreamError, match="Unexpected XML root element <html>") as exc_info:
            parse_rss(xhtml_err, source="atm:rss")
        assert exc_info.value.source == "atm:rss"

        # 3. Accept RDF (RSS 1.0) root element
        rdf_xml = (
            '<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#"'
            ' xmlns="http://purl.org/rss/1.0/">'
            "<item><title>RDF Alert</title><description>Details</description>"
            "<link>https://example.it/rdf/1</link></item>"
            "</rdf:RDF>"
        )
        rdf_items = parse_rss(rdf_xml, source="test:rdf")
        assert len(rdf_items) == 1
        assert rdf_items[0]["title"] == "RDF Alert"
        assert rdf_items[0]["link"] == "https://example.it/rdf/1"

        # 4. Support Atom <feed><entry>
        atom_xml = """<?xml version="1.0" encoding="UTF-8"?>
        <feed xmlns="http://www.w3.org/2005/Atom">
          <title>Transit Feed</title>
          <entry>
            <title><b>Metro</b> Maintenance</title>
            <summary type="html">&lt;p&gt;Night closure on M2&lt;/p&gt;</summary>
            <link rel="self" href="https://example.it/atom/self/1"/>
            <link rel="alternate" href="https://example.it/atom/1"/>
            <updated>2026-12-24T11:00:00Z</updated>
            <published>2026-12-24T10:00:00Z</published>
          </entry>
          <entry>
            <title>Bus Detour</title>
            <content type="html">&lt;div&gt;Route 90 diverted&lt;/div&gt;</content>
            <link href="https://example.it/atom/2"/>
            <updated>2026-12-24T09:00:00Z</updated>
          </entry>
        </feed>
        """
        atom_items = parse_rss(atom_xml, source="test:atom", limit=5)
        assert len(atom_items) == 2
        assert atom_items[0] == {
            "title": "Metro Maintenance",
            "description": "Night closure on M2",
            "link": "https://example.it/atom/1",
            "pub_date": "2026-12-24T10:00:00Z",
        }
        assert atom_items[1] == {
            "title": "Bus Detour",
            "description": "Route 90 diverted",
            "link": "https://example.it/atom/2",
            "pub_date": "2026-12-24T09:00:00Z",
        }

        # 5. Atom <summary type="xhtml"> strips namespaced <ns0:script> and separates <ns0:p>
        atom_xhtml = """<?xml version="1.0" encoding="UTF-8"?>
        <feed xmlns="http://www.w3.org/2005/Atom">
          <entry>
            <title>M1 Closure</title>
            <summary type="xhtml">
              <div xmlns="http://www.w3.org/1999/xhtml">
                <p>Metro M1 closed</p><p>Use bus M1S</p><script>bad()</script>
              </div>
            </summary>
            <link href="https://example.it/atom/xhtml"/>
          </entry>
        </feed>
        """
        xhtml_items = parse_rss(atom_xhtml, source="test:atom-xhtml")
        assert len(xhtml_items) == 1
        assert xhtml_items[0]["description"] == "Metro M1 closed Use bus M1S"
        assert "bad()" not in xhtml_items[0]["description"]

        # 6. Empty/whitespace RSS XML raises UpstreamError
        with pytest.raises(UpstreamError, match="Empty RSS XML response") as exc_empty:
            parse_rss("   \n\t  ", source="test:empty")
        assert exc_empty.value.source == "test:empty"

    def test_parse_rss_skips_blank_stubs_supports_content_encoded_and_guid_permalink(self) -> None:
        xml_doc = """<?xml version="1.0" encoding="UTF-8"?>
        <rss version="2.0" xmlns:content="http://purl.org/rss/1.0/modules/content/">
          <channel>
            <item>
              <pubDate>Thu, 24 Dec 2026 08:00:00 +0100</pubDate>
              <guid isPermaLink="false">urn:stub:blank</guid>
            </item>
            <item>
              <title>Only Content Encoded</title>
              <description></description>
              <content:encoded><![CDATA[<p>Full body</p><p>Second line</p>]]></content:encoded>
              <guid>https://example.it/posts/1</guid>
            </item>
            <item>
              <title>Description Wins Over Encoded</title>
              <content:encoded><![CDATA[<p>Fallback body</p>]]></content:encoded>
              <description>Primary summary</description>
              <guid isPermaLink="false">https://example.it/not-a-permalink</guid>
            </item>
            <item>
              <title>Non HTTP Guid Ignored</title>
              <content:encoded>Body</content:encoded>
              <guid isPermaLink="true">urn:uuid:12345</guid>
            </item>
          </channel>
        </rss>
        """
        items = parse_rss(xml_doc, source="test:rss-enhancements", limit=3)
        assert len(items) == 3
        assert items[0]["title"] == "Only Content Encoded"
        assert items[0]["description"] == "Full body Second line"
        assert items[0]["link"] == "https://example.it/posts/1"

        assert items[1]["title"] == "Description Wins Over Encoded"
        assert items[1]["description"] == "Primary summary"
        assert items[1]["link"] == ""

        assert items[2]["title"] == "Non HTTP Guid Ignored"
        assert items[2]["description"] == "Body"
        assert items[2]["link"] == ""

    def test_parse_rss_pub_date_rfc2822_iso8601_and_extreme_year(self) -> None:
        ts_rfc = _parse_rss_pub_date("Thu, 24 Dec 2026 10:30:00 +0100")
        ts_iso_z = _parse_rss_pub_date("2026-12-24T09:30:00Z")
        ts_iso_off = _parse_rss_pub_date("2026-12-24T10:30:00+01:00")
        assert ts_rfc is not None
        assert ts_iso_z == pytest.approx(ts_rfc)
        assert ts_iso_off == pytest.approx(ts_rfc)

        # Naive ISO date/datetime defaults to UTC
        assert _parse_rss_pub_date("2026-12-24T09:30:00") == pytest.approx(ts_rfc)

        # Extreme year 9999 overflow in astimezone(UTC) must return None, never crash
        assert _parse_rss_pub_date("Fri, 31 Dec 9999 23:59:59 -0500") is None
        assert _parse_rss_pub_date("0001-01-01T00:00:00+05:00") is None
        assert _parse_rss_pub_date("not-a-date") is None
        assert _parse_rss_pub_date("") is None
        assert _parse_rss_pub_date(None) is None

    def test_parse_rss_mixed_content_preserves_escaped_angle_brackets(self) -> None:
        xml_doc = """<?xml version="1.0" encoding="UTF-8"?>
        <rss version="2.0"><channel>
          <item>
            <title>Treno &lt;S5&gt; <b>soppresso</b> &lt;Milano&gt;</title>
            <description>Linea &lt;M2&gt; <i>rallentata</i> tra &lt;Loreto&gt; e Piola</description>
            <link>https://example.it/mixed</link>
          </item>
        </channel></rss>
        """
        items = parse_rss(xml_doc, source="test:mixed")
        assert len(items) == 1
        assert items[0]["title"] == "Treno <S5> soppresso <Milano>"
        assert items[0]["description"] == "Linea <M2> rallentata tra <Loreto> e Piola"

    def test_parse_rss_scopes_doctype_rejection_to_xml_prolog(self) -> None:
        # 1. <!DOCTYPE mentioned inside CDATA, escaped body text, or prolog comment parses cleanly
        xml_with_body_doctype = """<?xml version="1.0" encoding="UTF-8"?>
        <!-- comment mentioning <!DOCTYPE html> safely -->
        <rss version="2.0"><channel>
          <item>
            <title>Avviso portale</title>
            <description><![CDATA[Nota tecnica: il documento inizia con <!DOCTYPE html> e funziona.]]></description>
            <link>https://example.it/cdata-doctype</link>
          </item>
          <item>
            <title>Avviso testo</title>
            <description>Valore &lt;!DOCTYPE html&gt; in testo</description>
            <link>https://example.it/text-doctype</link>
          </item>
        </channel></rss>
        """
        items = parse_rss(xml_with_body_doctype, source="test:prolog")
        assert len(items) == 2
        assert items[0]["title"] == "Avviso portale"
        assert items[0]["description"] == "Nota tecnica: il documento inizia con e funziona."
        assert items[1]["title"] == "Avviso testo"
        assert items[1]["description"] == "Valore in testo"

        # 2. Real <!DOCTYPE / <!ENTITY in the XML prolog (even after PI/comments) is rejected
        for bad_xml in (
            '<?xml version="1.0"?><!-- header --><!DOCTYPE rss [<!ENTITY x "y">]><rss><channel/></rss>',
            "<!-- comment with <rss> tag --><!DOCTYPE rss><rss><channel/></rss>",
            '<?xml version="1.0"?><!ENTITY x "y"><rss><channel/></rss>',
        ):
            with pytest.raises(UpstreamError, match="DOCTYPE or ENTITY"):
                parse_rss(bad_xml, source="test:prolog")


class TestAlertsClient:
    async def test_get_atm_status_full_partial_failure_and_empty_stub(self, tmp_path: Path) -> None:
        fail_rss = [False]
        alert_payload: list[Any] = [
            {
                "id": 42,
                "alert_title": "Orario festivo",
                "alert_text": "<p>Servizio ridotto &amp; metro fino alle 23.</p><style>p{}</style>",
            }
        ]

        def handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            if url == "https://alert.atm.it/it":
                return httpx.Response(200, json=alert_payload[0])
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

            # Invalid language raises ValueError
            with pytest.raises(ValueError, match="Unsupported language"):
                await client.get_atm_status(lang="fr")

        # Empty ATM alert stubs (id=0 / id="" / id=None with empty title & text) -> service_alert is None
        for stub_idx, empty_stub in enumerate(
            [
                {"id": 0, "alert_title": "", "alert_text": ""},
                {"id": "", "alert_title": "   ", "alert_text": "<p></p>"},
                {"id": None, "alert_title": "", "alert_text": ""},
                {"id": "0", "alert_title": "", "alert_text": ""},
            ]
        ):
            alert_payload[0] = empty_stub
            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
                client = AlertsClient(HttpClient(_make_config(tmp_path / f"stub{stub_idx}"), client=raw))
                res_stub = await client.get_atm_status(lang="it")
                assert res_stub["service_alert"] is None

        # Test partial failure (RSS returns 500, alert & metro still succeed)
        alert_payload[0] = {"id": 42, "alert_title": "Orario festivo", "alert_text": "OK"}
        fail_rss[0] = True
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = AlertsClient(HttpClient(_make_config(tmp_path / "partial"), client=raw))
            res_partial = await client.get_atm_status(lang="it")
            assert res_partial["metro_status"]["M1"] == "Regolare"
            assert res_partial["service_alert"]["id"] == 42
            assert res_partial["infomobility_news"] == []
            assert len(res_partial["errors"]) == 1
            assert res_partial["errors"][0]["source"] == "atm:rss"

    async def test_get_atm_status_en_fetches_english_homepage_and_records_bad_alert_payload(
        self, tmp_path: Path
    ) -> None:
        seen_urls: list[str] = []
        alert_body: list[Any] = [{"id": 7, "alert_title": "Strike notice", "alert_text": "Reduced service"}]

        def handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            seen_urls.append(url)
            if url == "https://alert.atm.it/en":
                return httpx.Response(200, json=alert_body[0])
            if url == ATM_HOME_URL_EN:
                return httpx.Response(
                    200,
                    text=(
                        '<span id="ctl00_StatusLinee_lb_M1_Stato">Good service</span>'
                        '<span id="ctl00_StatusLinee_lb_M2_Stato">Good service</span>'
                        '<span id="ctl00_StatusLinee_lb_M3_Stato">Delays</span>'
                        '<span id="ctl00_StatusLinee_lb_M4_Stato">Good service</span>'
                        '<span id="ctl00_StatusLinee_lb_M5_Stato">Good service</span>'
                    ),
                )
            if "PublishingRSS.aspx" in url:
                return httpx.Response(200, text="<rss><channel></channel></rss>")
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = AlertsClient(HttpClient(_make_config(tmp_path), client=raw))
            res = await client.get_atm_status(lang="en")
            assert ATM_HOME_URL_EN in seen_urls
            assert ATM_HOME_URL not in seen_urls
            assert res["lang"] == "en"
            assert res["metro_status"]["M1"] == "Good service"
            assert res["metro_status"]["M3"] == "Delays"
            assert res["service_alert"]["alert_title"] == "Strike notice"
            assert res["errors"] == []

        # Non-mapping, non-list, non-None alert_res records an error in errors[]
        alert_body[0] = "unexpected-scalar"
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = AlertsClient(HttpClient(_make_config(tmp_path / "scalar"), client=raw))
            res_bad = await client.get_atm_status(lang="en")
            assert res_bad["service_alert"] is None
            assert res_bad["metro_status"]["M1"] == "Good service"
            assert len(res_bad["errors"]) == 1
            assert res_bad["errors"][0]["source"] == "atm:alert"

    async def test_get_atm_status_list_alert_payload_and_rss_parse_error(self, tmp_path: Path) -> None:
        alert_body: list[Any] = [
            [
                {"id": 0, "alert_title": "", "alert_text": ""},
                {"id": 99, "alert_title": "<b>Sciopero</b>", "alert_text": "<p>Venerdì</p>"},
                "ignored-non-mapping",
            ]
        ]

        def handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            if "alert.atm.it" in url:
                return httpx.Response(200, json=alert_body[0])
            if "default.aspx" in url:
                return httpx.Response(200, text='<span id="M1_Stato">Regolare</span>')
            if "PublishingRSS.aspx" in url:
                return httpx.Response(200, text="<rss><broken>")
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = AlertsClient(HttpClient(_make_config(tmp_path), client=raw))
            res = await client.get_atm_status(lang="it")
            assert res["metro_status"]["M1"] == "Regolare"
            assert res["service_alert"] == [{"id": 99, "alert_title": "Sciopero", "alert_text": "Venerdì"}]
            assert res["infomobility_news"] == []
            assert len(res["errors"]) == 1
            assert res["errors"][0]["source"] == "atm:rss"

        # List containing only empty alert stubs normalizes to None
        alert_body[0] = [{"id": 0, "alert_title": "", "alert_text": ""}]
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = AlertsClient(HttpClient(_make_config(tmp_path / "empty_list"), client=raw))
            res_empty = await client.get_atm_status(lang="it")
            assert res_empty["service_alert"] is None

    async def test_get_autoguidovie_alerts_partial_failure_and_area_validation(self, tmp_path: Path) -> None:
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
            assert res["count"] == 1
            assert res["total_matched"] == 1
            assert len(res["alerts"]) == 1
            assert res["alerts"][0]["area"] == "cremona"
            assert res["alerts"][0]["lines"] == ["K301"]
            assert len(res["errors"]) == 1
            assert res["errors"][0]["source"] == "autoguidovie:crema"

            with pytest.raises(ValueError, match="Unknown Autoguidovie area"):
                await client.get_autoguidovie_alerts(areas=["bergamo"])

            with pytest.raises(ValueError, match="areas must not be empty"):
                await client.get_autoguidovie_alerts(areas=[])

            with pytest.raises(ValueError, match="list of strings"):
                await client.get_autoguidovie_alerts(areas="cremona")  # type: ignore[arg-type]

            with pytest.raises(ValueError, match="list of strings"):
                await client.get_autoguidovie_alerts(areas=b"cremona")  # type: ignore[arg-type]

    async def test_get_autoguidovie_alerts_normalizes_concatenated_cdata_labels(self, tmp_path: Path) -> None:
        xml_doc = (
            "<rss><channel>"
            "<item>"
            "<title>Avviso festività</title>"
            "<description><![CDATA[Auguri da Il Team Autoguidovie"
            "CATEGORIA: Altra causaDATA INIZIO: 18/12/2026DATA FINE: 29/12/2026]]></description>"
            "<link>https://cremona.autoguidovie.it/1</link>"
            "</item>"
            "<item>"
            "<title>Avviso già spaziato</title>"
            "<description><![CDATA[CATEGORIA: Deviazione DATA INIZIO: 20/12/2026 DATA FINE: 22/12/2026]]></description>"
            "<link>https://cremona.autoguidovie.it/2</link>"
            "</item>"
            "</channel></rss>"
        )
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200, text=xml_doc))) as raw:
            client = AlertsClient(HttpClient(_make_config(tmp_path), client=raw))
            res = await client.get_autoguidovie_alerts(areas=["cremona"], limit=5)
            assert len(res["alerts"]) == 2
            assert res["alerts"][0]["description"] == (
                "Auguri da Il Team Autoguidovie CATEGORIA: Altra causa DATA INIZIO: 18/12/2026 DATA FINE: 29/12/2026"
            )
            assert res["alerts"][1]["description"] == (
                "CATEGORIA: Deviazione DATA INIZIO: 20/12/2026 DATA FINE: 22/12/2026"
            )

    async def test_get_autoguidovie_alerts_multi_area_date_sort_and_out_of_order_rss(self, tmp_path: Path) -> None:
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
            # All 10 cremona + 2 mise + 2 mb parsed before sorting/slicing
            assert res["total_matched"] == 14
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

        # Out-of-order RSS feed where the newest item is past index `limit` must NOT be dropped
        out_of_order_items = (
            "<item><title>Old 1</title><description>D</description>"
            "<pubDate>Mon, 01 Dec 2026 08:00:00 +0100</pubDate></item>"
            "<item><title>Old 2</title><description>D</description>"
            "<pubDate>Tue, 02 Dec 2026 08:00:00 +0100</pubDate></item>"
            "<item><title>Old 3</title><description>D</description>"
            "<pubDate>Wed, 03 Dec 2026 08:00:00 +0100</pubDate></item>"
            "<item><title>Newest Late In Feed</title><description>D</description>"
            "<pubDate>Thu, 24 Dec 2026 12:00:00 +0100</pubDate></item>"
        )
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda r: httpx.Response(200, text=f"<rss><channel>{out_of_order_items}</channel></rss>")
            )
        ) as raw:
            client = AlertsClient(HttpClient(_make_config(tmp_path / "ooo"), client=raw))
            res_ooo = await client.get_autoguidovie_alerts(areas=["cremona"], limit=2)
            assert res_ooo["total_matched"] == 4
            assert [a["title"] for a in res_ooo["alerts"]] == ["Newest Late In Feed", "Old 3"]

        # Also verify round-robin interleaving for unparseable/tied dates and dated-before-undated
        def undated_handler(request: httpx.Request) -> httpx.Response:
            host = request.url.host
            if host == "cremona.autoguidovie.it":
                items = "".join(f"<item><title>CR-{i}</title><description>D</description></item>" for i in range(4))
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
            res_rr = await client.get_autoguidovie_alerts(areas=["cremona", "milanosudest", "monzabrianza"], limit=5)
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
                        "content": {"rendered": "<div>Corse sospese.<script>x()</script></div>"},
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
            assert "\u2013" in alert["title"]
            assert alert["excerpt"] == "Corse sospese temporaneamente."
            assert alert["content"] == "Corse sospese."

    async def test_get_navigazione_laghi_leading_non_dicts_and_clean_str_fields(self, tmp_path: Path) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                json=[
                    None,
                    "not-a-dict",
                    42,
                    {
                        "id": 902,
                        "date": "2026-12-24T09:00:00",
                        "link": "https://www.navigazionelaghi.it/avvisi/902",
                        "title": ["unexpected", "list"],
                        "excerpt": True,
                        "content": {"no_rendered": "ignored"},
                    },
                    {
                        "id": 903,
                        "date": "2026-12-24T10:00:00",
                        "link": "https://www.navigazionelaghi.it/avvisi/903",
                        "title": {"rendered": "Secondo avviso"},
                        "excerpt": {"rendered": "Dettaglio"},
                        "content": {"rendered": "Corpo"},
                    },
                ],
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = AlertsClient(HttpClient(_make_config(tmp_path), client=raw))
            res = await client.get_navigazione_laghi_alerts(limit=1)
            assert res["count"] == 1
            assert res["total_matched"] == 2
            assert len(res["alerts"]) == 1
            alert = res["alerts"][0]
            assert alert["id"] == 902
            assert alert["title"] == ""
            assert alert["excerpt"] == ""
            assert alert["content"] == ""

    async def test_limit_caps_at_100_across_alert_methods(self, tmp_path: Path) -> None:
        seen_per_page: list[str] = []
        many_rss_items = "".join(
            f"<item><title>Item {i}</title><description>D</description></item>" for i in range(120)
        )

        def handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            if "wp-json/wp/v2/avvisi" in url:
                seen_per_page.append(request.url.params["per_page"])
                return httpx.Response(200, json=[])
            if "alert.atm.it" in url:
                return httpx.Response(200, json={})
            if "default.aspx" in url:
                return httpx.Response(200, text='<span id="M1_Stato">Regolare</span>')
            return httpx.Response(200, text=f"<rss><channel>{many_rss_items}</channel></rss>")

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = AlertsClient(HttpClient(_make_config(tmp_path), client=raw))
            await client.get_navigazione_laghi_alerts(limit=500)
            await client.get_navigazione_laghi_alerts(limit=0)
            assert seen_per_page == ["100", "1"]

            res_atm = await client.get_atm_status(limit=500)
            assert len(res_atm["infomobility_news"]) == 100

            res_ag = await client.get_autoguidovie_alerts(areas=["cremona"], limit=500)
            assert len(res_ag["alerts"]) == 100
            assert res_ag["total_matched"] == 120

    async def test_alerts_gather_reraises_cancelled_error(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200, json=[]))) as raw:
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

    async def test_get_lombardia_alerts_di_concurrent_and_upfront_validation(self, tmp_path: Path) -> None:
        trenord_kwargs: dict[str, Any] = {}
        muoversi_kwargs: dict[str, Any] = {}
        http_calls = 0

        async def fake_trenord(**kwargs: Any) -> dict[str, Any]:
            trenord_kwargs.clear()
            trenord_kwargs.update(kwargs)
            return {
                "source": "trenord",
                "count": 1,
                "total_direttrici": 42,
                "direttrici": [
                    {
                        "code": "D001",
                        "name": "Milano-Bergamo",
                        "description": "Milano-Bergamo",
                        "alert": True,
                        "severity_code": 2,
                        "news": [
                            {
                                "title": "Ritardi sulla linea",
                                "description": "Rallentamenti fino a 15 minuti.",
                                "updated_at": "2026-12-24T09:00:00",
                            }
                        ],
                    }
                ],
            }

        async def fake_muoversi(**kwargs: Any) -> dict[str, Any]:
            muoversi_kwargs.clear()
            muoversi_kwargs.update(kwargs)
            return {"notices": [{"title": "Avviso Regione Lombardia"}]}

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal http_calls
            http_calls += 1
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
            http = HttpClient(_make_config(tmp_path), client=raw)
            client = AlertsClient(
                http,
                get_trenord_alerts=fake_trenord,
                get_muoversi_notices=fake_muoversi,
            )
            assert client._http is http

            # Upfront validation: invalid lang rejected BEFORE any HTTP/DI call even if ATM not in sources
            with pytest.raises(ValueError, match="Unsupported language"):
                await client.get_lombardia_alerts(sources=["trenord"], lang="fr")
            with pytest.raises(ValueError, match="sources must not be empty"):
                await client.get_lombardia_alerts(sources=[])
            with pytest.raises(ValueError, match="Unknown alert source"):
                await client.get_lombardia_alerts(sources=["invalid_source"])
            with pytest.raises(ValueError, match="list of strings"):
                await client.get_lombardia_alerts(sources="atm")  # type: ignore[arg-type]
            with pytest.raises(ValueError, match="list of strings"):
                await client.get_lombardia_alerts(sources=b"atm")  # type: ignore[arg-type]
            assert http_calls == 0
            assert trenord_kwargs == {}

            res = await client.get_lombardia_alerts(lang="en", limit_per_source=7)

            assert set(res["sources_requested"]) == {
                "atm",
                "trenord",
                "autoguidovie",
                "navigazione_laghi",
                "muoversi",
            }
            assert trenord_kwargs == {"alerts_only": True, "news_limit": 7}
            assert muoversi_kwargs == {"limit": 7}
            assert res["results"]["trenord"]["direttrici"][0]["code"] == "D001"
            assert res["results"]["muoversi"]["notices"][0]["title"] == "Avviso Regione Lombardia"
            assert res["results"]["atm"]["metro_status"]["M1"] == "Regolare"
            assert "errors" not in res["results"]["atm"]
            assert "errors" not in res["results"]["autoguidovie"]
            assert "navigazione_laghi" not in res["results"]
            assert any(e["source"] == "navigazione_laghi" for e in res["errors"])

    async def test_get_lombardia_alerts_caps_trenord_direttrici_and_news_limit(self, tmp_path: Path) -> None:
        seen_trenord_kwargs: list[dict[str, Any]] = []

        async def fake_trenord(**kwargs: Any) -> dict[str, Any]:
            seen_trenord_kwargs.append(dict(kwargs))
            return {
                "source": "trenord",
                "count": 5,
                "total_direttrici": 42,
                "direttrici": [
                    {
                        "code": f"D00{i}",
                        "name": f"Linea {i}",
                        "description": f"Direttrice {i}",
                        "alert": True,
                        "severity_code": 1,
                        "news": [],
                    }
                    for i in range(1, 6)
                ],
            }

        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200))) as raw:
            client = AlertsClient(
                HttpClient(_make_config(tmp_path), client=raw),
                get_trenord_alerts=fake_trenord,
            )
            res = await client.get_lombardia_alerts(sources=["trenord"], limit_per_source=2)
            assert seen_trenord_kwargs[-1] == {"alerts_only": True, "news_limit": 2}
            tn = res["results"]["trenord"]
            assert tn["count"] == 2
            assert tn["total_alerted_direttrici"] == 5
            assert tn["total_direttrici"] == 42
            assert [d["code"] for d in tn["direttrici"]] == ["D001", "D002"]

            # limit_per_source=10 forwards news_limit=10 (no artificial cap of 3)
            await client.get_lombardia_alerts(sources=["trenord"], limit_per_source=10)
            assert seen_trenord_kwargs[-1] == {"alerts_only": True, "news_limit": 10}

            # limit_per_source=50 caps news_limit at Trenord's maximum of 20
            await client.get_lombardia_alerts(sources=["trenord"], limit_per_source=50)
            assert seen_trenord_kwargs[-1] == {"alerts_only": True, "news_limit": 20}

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
            # Inner errors are popped out of results[src] and surfaced once in top-level errors
            assert "errors" not in res["results"]["atm"]
            assert "errors" not in res["results"]["autoguidovie"]
            atm_errors = [e for e in res["errors"] if e["source"].startswith("atm:")]
            ag_errors = [e for e in res["errors"] if e["source"].startswith("autoguidovie:")]
            assert len(atm_errors) == 3
            assert len(ag_errors) == 6
            assert any(e["source"] == "navigazione_laghi" for e in res["errors"])
            assert len(res["errors"]) == 10

            # Explicitly requesting unconfigured DI sources logs structured errors without crashing
            res_explicit = await client.get_lombardia_alerts(sources=["trenord", "muoversi"])
            assert res_explicit["results"] == {}
            assert {e["source"] for e in res_explicit["errors"]} == {"trenord", "muoversi"}

    async def test_transient_malformed_alert_feeds_do_not_poison_cache(self, tmp_path: Path) -> None:
        counts = {"atm_rss": 0, "atm_html": 0, "ag_rss": 0, "laghi": 0}

        def handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            if "alert.atm.it" in url:
                return httpx.Response(200, json={"id": 0, "alert_title": "", "alert_text": ""})
            if "default.aspx" in url:
                counts["atm_html"] += 1
                if counts["atm_html"] == 1:
                    return httpx.Response(200, text="   ")
                return httpx.Response(200, text='<span id="M1_Stato">Regolare</span>')
            if "PublishingRSS.aspx" in url:
                counts["atm_rss"] += 1
                if counts["atm_rss"] == 1:
                    return httpx.Response(200, text="<html><body>503 Maintenance</body></html>")
                return httpx.Response(
                    200,
                    text=(
                        "<rss><channel><item><title>ATM Recovered</title>"
                        "<description>OK</description><link>https://www.atm.it/ok</link></item></channel></rss>"
                    ),
                )
            if "cremona.autoguidovie.it/rss" in url:
                counts["ag_rss"] += 1
                if counts["ag_rss"] == 1:
                    return httpx.Response(200, text="<rss><broken>")
                return httpx.Response(
                    200,
                    text=(
                        "<rss><channel><item><title>AG Recovered</title>"
                        "<description>OK</description><link>https://cremona.autoguidovie.it/ok</link></item></channel></rss>"
                    ),
                )
            if "navigazionelaghi.it" in url:
                counts["laghi"] += 1
                if counts["laghi"] == 1:
                    return httpx.Response(200, json={"code": "rest_error", "message": "temporary"})
                return httpx.Response(
                    200,
                    json=[
                        {
                            "id": 101,
                            "date": "2026-12-24T09:00:00",
                            "link": "https://www.navigazionelaghi.it/avvisi/101",
                            "title": {"rendered": "Laghi Recovered"},
                            "excerpt": {"rendered": "<p>OK</p>"},
                            "content": {"rendered": "<p>OK</p>"},
                        }
                    ],
                )
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = AlertsClient(HttpClient(_make_config(tmp_path), client=raw))

            # 1. ATM: 1st call sees blank HTML + XHTML error page RSS -> errors, nothing bad cached
            atm_1 = await client.get_atm_status(lang="it")
            assert {e["source"] for e in atm_1["errors"]} == {"atm:metro_status", "atm:rss"}
            assert atm_1["infomobility_news"] == []

            # 2nd call refetches both HTML and RSS and succeeds cleanly
            atm_2 = await client.get_atm_status(lang="it")
            assert atm_2["errors"] == []
            assert atm_2["metro_status"]["M1"] == "Regolare"
            assert [n["title"] for n in atm_2["infomobility_news"]] == ["ATM Recovered"]
            assert counts["atm_html"] == 2
            assert counts["atm_rss"] == 2

            # 2. Autoguidovie: 1st call sees broken XML -> error, not cached; 2nd call succeeds
            ag_1 = await client.get_autoguidovie_alerts(areas=["cremona"])
            assert len(ag_1["errors"]) == 1
            assert ag_1["alerts"] == []
            ag_2 = await client.get_autoguidovie_alerts(areas=["cremona"])
            assert ag_2["errors"] == []
            assert [a["title"] for a in ag_2["alerts"]] == ["AG Recovered"]
            assert counts["ag_rss"] == 2

            # 3. Navigazione Laghi: 1st call sees dict error -> UpstreamError, not cached; 2nd call succeeds
            with pytest.raises(UpstreamError) as exc_laghi:
                await client.get_navigazione_laghi_alerts(limit=5)
            assert exc_laghi.value.source == "navigazione_laghi"

            laghi_2 = await client.get_navigazione_laghi_alerts(limit=5)
            assert laghi_2["count"] == 1
            assert laghi_2["alerts"][0]["title"] == "Laghi Recovered"
            assert counts["laghi"] == 2

    async def test_get_lombardia_alerts_sources_dedup_whitespace_and_non_str(self, tmp_path: Path) -> None:
        def handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            if "alert.atm.it" in url:
                return httpx.Response(200, json={})
            if "default.aspx" in url:
                return httpx.Response(200, text='<span id="M1_Stato">Regolare</span>')
            if "PublishingRSS.aspx" in url:
                return httpx.Response(200, text="<rss><channel></channel></rss>")
            if "navigazionelaghi.it" in url:
                return httpx.Response(200, json=[])
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as raw:
            client = AlertsClient(HttpClient(_make_config(tmp_path), client=raw))
            res = await client.get_lombardia_alerts(sources=[" ATM ", "atm", " Navigazione_Laghi "])
            assert res["sources_requested"] == ["atm", "navigazione_laghi"]
            assert set(res["results"].keys()) == {"atm", "navigazione_laghi"}

            for bad_sources in ([123], [None], ["atm", 456]):
                with pytest.raises(ValueError, match="Unknown alert source"):
                    await client.get_lombardia_alerts(sources=bad_sources)  # type: ignore[arg-type]
