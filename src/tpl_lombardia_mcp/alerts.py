"""Unified Lombardia transit alerts & ATM Metro M1-M5 live status aggregator."""

from __future__ import annotations

import asyncio
import html
import re
import xml.etree.ElementTree as ET
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
from typing import Any

from .http_client import HttpClient, UpstreamError

ATM_ALERT_BASE_URL = "https://alert.atm.it"
ATM_HOME_URL = "https://www.atm.it/it/Pagine/default.aspx"
ATM_INFOMOBILITY_RSS_URL = (
    "https://www.atm.it/_layouts/atm/apps/PublishingRSS.aspx"
    "?web=388a6572-890f-4e0f-a3c7-a3dd463f7252&c=News%20Infomobilita"
)
NAVIGAZIONE_LAGHI_ALERTS_URL = "https://www.navigazionelaghi.it/wp-json/wp/v2/avvisi"

AUTOGUIDOVIE_RSS_FEEDS: dict[str, str] = {
    "cremona": "https://cremona.autoguidovie.it/rss",
    "milanosudest": "https://milanosudest.autoguidovie.it/rss",
    "monzabrianza": "https://monzabrianza.autoguidovie.it/rss",
    "crema": "https://crema.autoguidovie.it/rss",
    "paderno": "https://paderno.autoguidovie.it/rss",
    "milanosudovest": "https://milanosudovest.autoguidovie.it/rss",
}

VALID_ALERT_SOURCES: tuple[str, ...] = (
    "atm",
    "trenord",
    "autoguidovie",
    "navigazione_laghi",
    "muoversi",
)

_METRO_LINES: tuple[str, ...] = ("M1", "M2", "M3", "M4", "M5")
_SKIP_TAGS = frozenset({"script", "style"})
_BLOCK_TAGS = frozenset({"p", "li", "div", "tr", "h1", "h2", "h3", "h4", "h5", "h6"})
_VOID_TAGS = frozenset(
    {"area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "param", "source", "track", "wbr"}
)
_HSPACE_RE = re.compile(r"[ \t\r\f\v\u00a0]+")


class _HtmlStripper(HTMLParser):
    """Stdlib HTMLParser that strips tags, skips <script>/<style> bodies, and normalizes breaks."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._skip_depth = 0
        self._parts: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        t = tag.lower()
        if t in _SKIP_TAGS:
            self._skip_depth += 1
            return
        if self._skip_depth > 0:
            return
        if t == "br" or t in _BLOCK_TAGS:
            self._parts.append("\n")

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if self._skip_depth > 0:
            return
        t = tag.lower()
        if t == "br" or t in _BLOCK_TAGS:
            self._parts.append("\n")

    def handle_endtag(self, tag: str) -> None:
        t = tag.lower()
        if t in _SKIP_TAGS:
            self._skip_depth = max(0, self._skip_depth - 1)
            return
        if self._skip_depth > 0:
            return
        if t in _BLOCK_TAGS:
            self._parts.append("\n")

    def handle_data(self, data: str) -> None:
        if self._skip_depth == 0:
            self._parts.append(data)

    def get_text(self) -> str:
        raw = html.unescape("".join(self._parts))
        lines = [_HSPACE_RE.sub(" ", line).strip() for line in raw.splitlines()]
        return "\n".join(line for line in lines if line)


def strip_html(raw: str | None) -> str:
    """Safely strip HTML tags (excluding <script>/<style> bodies) and normalize whitespace."""
    if not raw:
        return ""
    parser = _HtmlStripper()
    parser.feed(raw)
    parser.close()
    return parser.get_text()


class _AtmMetroStatusParser(HTMLParser):
    """Parse ATM homepage HTML elements with id M1_Stato..M5_Stato (exact or ASP.NET prefixed)."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._skip_depth = 0
        self._active_line: str | None = None
        self._active_depth = 0
        self._buffers: dict[str, list[str]] = {line: [] for line in _METRO_LINES}
        self._captured: dict[str, str] = {}

    @staticmethod
    def _match_metro_line(element_id: str | None) -> str | None:
        if not element_id:
            return None
        upper = element_id.strip().upper()
        for line in _METRO_LINES:
            suffix = f"{line}_STATO"
            if upper == suffix or upper.endswith(f"_{suffix}"):
                return line
        return None

    @staticmethod
    def _clean_buffer(parts: list[str]) -> str:
        return re.sub(r"\s+", " ", html.unescape("".join(parts))).strip()

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        t = tag.lower()
        if t in _SKIP_TAGS:
            self._skip_depth += 1
            return
        if self._skip_depth > 0:
            return

        if self._active_line is not None:
            if t == "br":
                self._buffers[self._active_line].append(" ")
            elif t not in _VOID_TAGS:
                self._active_depth += 1
            return

        attr_map = {k.lower(): v for k, v in attrs}
        matched = self._match_metro_line(attr_map.get("id"))
        if matched is not None and t not in _VOID_TAGS and matched not in self._captured:
            self._active_line = matched
            self._active_depth = 1
            self._buffers[matched] = []

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if self._skip_depth > 0:
            return
        if self._active_line is not None and tag.lower() == "br":
            self._buffers[self._active_line].append(" ")

    def handle_endtag(self, tag: str) -> None:
        t = tag.lower()
        if t in _SKIP_TAGS:
            self._skip_depth = max(0, self._skip_depth - 1)
            return
        if self._skip_depth > 0:
            return
        if t in _VOID_TAGS:
            return
        if self._active_line is not None:
            self._active_depth -= 1
            if self._active_depth <= 0:
                line = self._active_line
                text = self._clean_buffer(self._buffers[line])
                if text:
                    self._captured[line] = text
                self._active_line = None
                self._active_depth = 0

    def handle_data(self, data: str) -> None:
        if self._skip_depth == 0 and self._active_line is not None:
            self._buffers[self._active_line].append(data)

    def get_status(self) -> dict[str, str]:
        result: dict[str, str] = {}
        for line in _METRO_LINES:
            text = self._captured.get(line) or self._clean_buffer(self._buffers[line])
            result[line] = text if text else "unknown"
        return result


def parse_atm_metro_status(html_text: str) -> dict[str, str]:
    """Extract live status for ATM Metro M1-M5, falling back gracefully to 'unknown'."""
    if not html_text:
        return {line: "unknown" for line in _METRO_LINES}
    parser = _AtmMetroStatusParser()
    parser.feed(html_text)
    parser.close()
    return parser.get_status()


def _local_tag(tag: str) -> str:
    if "}" in tag:
        return tag.rsplit("}", 1)[1].lower()
    return tag.lower()


def parse_rss(
    xml_text: str,
    *,
    source: str,
    limit: int = 10,
    include_lines: bool = False,
) -> list[dict[str, Any]]:
    """Parse an RSS 2.0 XML feed safely, stripping HTML and preserving Autoguidovie <linea> tags."""
    trimmed = xml_text.strip()
    if not trimmed:
        raise UpstreamError(source=source, message="Empty RSS XML response.")

    try:
        root = ET.fromstring(trimmed)
    except ET.ParseError as exc:
        raise UpstreamError(
            source=source,
            message=f"Failed to parse RSS XML: {exc}",
        ) from exc

    effective_limit = max(1, int(limit))
    items: list[dict[str, Any]] = []

    for elem in root.iter():
        if _local_tag(elem.tag) != "item":
            continue
        title = ""
        description = ""
        link = ""
        pub_date = ""
        lines: list[str] = []
        seen_lines: set[str] = set()

        for child in elem:
            child_tag = _local_tag(child.tag)
            text = (child.text or "").strip()
            if child_tag == "title" and not title:
                title = strip_html(text)
            elif child_tag == "description" and not description:
                description = strip_html(text)
            elif child_tag == "link" and not link:
                link = text
            elif child_tag in ("pubdate", "date", "published") and not pub_date:
                pub_date = text
            elif child_tag == "linea" and text:
                if text not in seen_lines:
                    seen_lines.add(text)
                    lines.append(text)

        entry: dict[str, Any] = {
            "title": title,
            "description": description,
            "link": link,
            "pub_date": pub_date,
        }
        if include_lines or lines:
            entry["lines"] = lines
        items.append(entry)
        if len(items) >= effective_limit:
            break

    return items


def _parse_rss_pub_date(pub_date: str | None) -> float | None:
    """Parse an RFC 2822 RSS pubDate into a UTC POSIX timestamp, returning None if unparseable."""
    if not pub_date or not pub_date.strip():
        return None
    try:
        dt = parsedate_to_datetime(pub_date.strip())
    except (TypeError, ValueError, IndexError, OverflowError):
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    else:
        dt = dt.astimezone(UTC)
    return dt.timestamp()


def _error_dict(source: str, exc: BaseException) -> dict[str, Any]:
    if isinstance(exc, UpstreamError):
        return exc.to_dict()
    return {"source": source, "error": str(exc)}


def _parse_atm_alert_payload(payload: Any) -> dict[str, Any] | list[dict[str, Any]] | None:
    def _clean_one(obj: Mapping[str, Any]) -> dict[str, Any] | None:
        title = strip_html(str(obj.get("alert_title") or ""))
        text = strip_html(str(obj.get("alert_text") or ""))
        alert_id = obj.get("id")
        if alert_id is None and not title and not text:
            return None
        return {
            "id": alert_id,
            "alert_title": title,
            "alert_text": text,
        }

    if isinstance(payload, Mapping):
        return _clean_one(payload)
    if isinstance(payload, list):
        cleaned = [item for entry in payload if isinstance(entry, Mapping) and (item := _clean_one(entry))]
        return cleaned if cleaned else None
    return None


class AlertsClient:
    """Client for ATM status/alerts, Autoguidovie RSS, Navigazione Laghi, and unified Lombardia alerts."""

    def __init__(
        self,
        http: HttpClient,
        *,
        get_trenord_alerts: Callable[..., Awaitable[dict[str, Any]]] | None = None,
        get_muoversi_notices: Callable[..., Awaitable[dict[str, Any]]] | None = None,
    ) -> None:
        self.http = http
        self._get_trenord_alerts = get_trenord_alerts
        self._get_muoversi_notices = get_muoversi_notices

    async def get_atm_status(self, *, lang: str = "it", limit: int = 10) -> dict[str, Any]:
        """Fetch ATM live alert banner, Metro M1-M5 status, and Infomobilità RSS concurrently."""
        norm_lang = lang.strip().lower() or "it"
        if norm_lang not in ("it", "en"):
            raise UpstreamError(
                source="atm",
                message=f"Unsupported ATM alert language: {lang!r}.",
                hint="Valid languages: 'it', 'en'.",
            )

        effective_limit = max(1, int(limit))
        alert_res, metro_res, rss_res = await asyncio.gather(
            self.http.get_json(
                f"{ATM_ALERT_BASE_URL}/{norm_lang}",
                source="atm:alert",
                cache_ttl=60.0,
            ),
            self.http.get_text(
                ATM_HOME_URL,
                source="atm:metro_status",
                cache_ttl=60.0,
            ),
            self.http.get_text(
                ATM_INFOMOBILITY_RSS_URL,
                source="atm:rss",
                cache_ttl=300.0,
            ),
            return_exceptions=True,
        )
        for outcome in (alert_res, metro_res, rss_res):
            if isinstance(outcome, BaseException) and not isinstance(outcome, Exception):
                raise outcome

        errors: list[dict[str, Any]] = []

        service_alert: dict[str, Any] | list[dict[str, Any]] | None = None
        if isinstance(alert_res, Exception):
            errors.append(_error_dict("atm:alert", alert_res))
        else:
            service_alert = _parse_atm_alert_payload(alert_res)

        if isinstance(metro_res, Exception):
            metro_status = {line: "unknown" for line in _METRO_LINES}
            errors.append(_error_dict("atm:metro_status", metro_res))
        else:
            metro_status = parse_atm_metro_status(metro_res)

        infomobility_news: list[dict[str, Any]] = []
        if isinstance(rss_res, Exception):
            errors.append(_error_dict("atm:rss", rss_res))
        else:
            try:
                infomobility_news = parse_rss(rss_res, source="atm:rss", limit=effective_limit)
            except UpstreamError as exc:
                errors.append(exc.to_dict())

        return {
            "source": "atm",
            "lang": norm_lang,
            "metro_status": metro_status,
            "service_alert": service_alert,
            "infomobility_news": infomobility_news,
            "errors": errors,
        }

    async def get_autoguidovie_alerts(
        self,
        *,
        areas: list[str] | None = None,
        limit: int = 10,
    ) -> dict[str, Any]:
        """Fetch Autoguidovie regional RSS feeds concurrently with partial-failure tolerance."""
        if areas is None:
            selected_areas = list(AUTOGUIDOVIE_RSS_FEEDS.keys())
        else:
            selected_areas = []
            seen: set[str] = set()
            invalid: list[str] = []
            for raw_area in areas:
                area = raw_area.strip().lower()
                if area not in AUTOGUIDOVIE_RSS_FEEDS:
                    invalid.append(raw_area)
                elif area not in seen:
                    seen.add(area)
                    selected_areas.append(area)
            if invalid:
                valid_list = ", ".join(AUTOGUIDOVIE_RSS_FEEDS.keys())
                raise UpstreamError(
                    source="autoguidovie",
                    message=f"Unknown Autoguidovie area(s): {', '.join(invalid)}.",
                    hint=f"Valid areas: {valid_list}",
                )

        effective_limit = max(1, int(limit))
        responses = await asyncio.gather(
            *(
                self.http.get_text(
                    AUTOGUIDOVIE_RSS_FEEDS[area],
                    source=f"autoguidovie:{area}",
                    cache_ttl=300.0,
                )
                for area in selected_areas
            ),
            return_exceptions=True,
        )
        for resp in responses:
            if isinstance(resp, BaseException) and not isinstance(resp, Exception):
                raise resp

        sortable_alerts: list[tuple[tuple[bool, float, int, int], dict[str, Any]]] = []
        errors: list[dict[str, Any]] = []

        for area_idx, (area, resp) in enumerate(zip(selected_areas, responses, strict=True)):
            source_name = f"autoguidovie:{area}"
            if isinstance(resp, Exception):
                errors.append(_error_dict(source_name, resp))
                continue
            try:
                parsed = parse_rss(resp, source=source_name, limit=effective_limit, include_lines=True)
            except UpstreamError as exc:
                errors.append(exc.to_dict())
                continue
            ts_counts: dict[float | None, int] = {}
            for item in parsed:
                item["area"] = area
                ts = _parse_rss_pub_date(item.get("pub_date"))
                occ_idx = ts_counts.get(ts, 0)
                ts_counts[ts] = occ_idx + 1
                sort_key = (ts is None, -(ts or 0.0), occ_idx, area_idx)
                sortable_alerts.append((sort_key, item))

        sortable_alerts.sort(key=lambda entry: entry[0])
        all_alerts = [item for _, item in sortable_alerts]

        return {
            "source": "autoguidovie",
            "areas": selected_areas,
            "alerts": all_alerts[:effective_limit],
            "total_matched": len(all_alerts),
            "errors": errors,
        }

    async def get_navigazione_laghi_alerts(self, *, limit: int = 10) -> dict[str, Any]:
        """Fetch Navigazione Laghi (Como, Maggiore, Garda) service alerts via WordPress REST API."""
        effective_limit = min(100, max(1, int(limit)))
        payload = await self.http.get_json(
            NAVIGAZIONE_LAGHI_ALERTS_URL,
            source="navigazione_laghi",
            params={"per_page": effective_limit},
            cache_ttl=300.0,
        )
        if not isinstance(payload, list):
            raise UpstreamError(
                source="navigazione_laghi",
                message="Unexpected non-list JSON response from Navigazione Laghi WP REST API.",
            )

        alerts: list[dict[str, Any]] = []
        for post in payload[:effective_limit]:
            if not isinstance(post, Mapping):
                continue
            title_obj = post.get("title")
            excerpt_obj = post.get("excerpt")
            content_obj = post.get("content")
            title_raw = title_obj.get("rendered") if isinstance(title_obj, Mapping) else title_obj
            excerpt_raw = excerpt_obj.get("rendered") if isinstance(excerpt_obj, Mapping) else excerpt_obj
            content_raw = content_obj.get("rendered") if isinstance(content_obj, Mapping) else content_obj

            alerts.append(
                {
                    "id": post.get("id"),
                    "date": post.get("date"),
                    "link": post.get("link"),
                    "title": strip_html(str(title_raw or "")),
                    "excerpt": strip_html(str(excerpt_raw or "")),
                    "content": strip_html(str(content_raw or "")),
                }
            )

        return {
            "source": "navigazione_laghi",
            "alerts": alerts,
            "total_matched": len(alerts),
        }

    async def get_lombardia_alerts(
        self,
        *,
        sources: list[str] | None = None,
        lang: str = "it",
        limit_per_source: int = 10,
    ) -> dict[str, Any]:
        """Aggregate alerts concurrently across selected Lombardia transit sources."""
        effective_limit = max(1, int(limit_per_source))

        if sources is None:
            selected: list[str] = ["atm"]
            if self._get_trenord_alerts is not None:
                selected.append("trenord")
            selected.extend(["autoguidovie", "navigazione_laghi"])
            if self._get_muoversi_notices is not None:
                selected.append("muoversi")
        else:
            selected = []
            seen: set[str] = set()
            invalid: list[str] = []
            for raw_src in sources:
                src = raw_src.strip().lower()
                if src not in VALID_ALERT_SOURCES:
                    invalid.append(raw_src)
                elif src not in seen:
                    seen.add(src)
                    selected.append(src)
            if invalid:
                raise UpstreamError(
                    source="alerts",
                    message=f"Unknown alert source(s): {', '.join(invalid)}.",
                    hint=f"Valid sources: {', '.join(VALID_ALERT_SOURCES)}",
                )

        tasks: list[tuple[str, Awaitable[dict[str, Any]]]] = []
        errors: list[dict[str, Any]] = []

        for src in selected:
            if src == "atm":
                tasks.append((src, self.get_atm_status(lang=lang, limit=effective_limit)))
            elif src == "autoguidovie":
                tasks.append((src, self.get_autoguidovie_alerts(limit=effective_limit)))
            elif src == "navigazione_laghi":
                tasks.append((src, self.get_navigazione_laghi_alerts(limit=effective_limit)))
            elif src == "trenord":
                if self._get_trenord_alerts is None:
                    errors.append(
                        {
                            "source": "trenord",
                            "error": "Trenord alerts provider is not configured on AlertsClient.",
                        }
                    )
                else:
                    tasks.append(
                        (src, self._get_trenord_alerts(alerts_only=True, news_limit=3))
                    )
            elif src == "muoversi":
                if self._get_muoversi_notices is None:
                    errors.append(
                        {
                            "source": "muoversi",
                            "error": "Muoversi notices provider is not configured on AlertsClient.",
                        }
                    )
                else:
                    tasks.append((src, self._get_muoversi_notices(limit=effective_limit)))

        raw_results = await asyncio.gather(*(coro for _, coro in tasks), return_exceptions=True)
        for outcome in raw_results:
            if isinstance(outcome, BaseException) and not isinstance(outcome, Exception):
                raise outcome

        results_by_source: dict[str, Any] = {}
        for (src, _), outcome in zip(tasks, raw_results, strict=True):
            if isinstance(outcome, Exception):
                errors.append(_error_dict(src, outcome))
                continue
            if src == "trenord" and isinstance(outcome, Mapping):
                raw_direttrici = outcome.get("direttrici")
                if isinstance(raw_direttrici, list):
                    total_alerted = len(raw_direttrici)
                    capped = raw_direttrici[:effective_limit]
                    outcome = {
                        **outcome,
                        "count": len(capped),
                        "total_alerted_direttrici": total_alerted,
                        "direttrici": capped,
                    }
            results_by_source[src] = outcome
            sub_errors = outcome.get("errors") if isinstance(outcome, Mapping) else None
            if isinstance(sub_errors, list) and sub_errors:
                errors.extend(sub_errors)

        return {
            "sources_requested": selected,
            "lang": lang.strip().lower() or "it",
            "results": results_by_source,
            "errors": errors,
        }


__all__ = [
    "ATM_ALERT_BASE_URL",
    "ATM_HOME_URL",
    "ATM_INFOMOBILITY_RSS_URL",
    "AUTOGUIDOVIE_RSS_FEEDS",
    "AlertsClient",
    "NAVIGAZIONE_LAGHI_ALERTS_URL",
    "VALID_ALERT_SOURCES",
    "parse_atm_metro_status",
    "parse_rss",
    "strip_html",
]
