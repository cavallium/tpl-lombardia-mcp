"""Unified Lombardia transit alerts & ATM Metro M1-M5 live status aggregator."""

from __future__ import annotations

import html
import re
import xml.etree.ElementTree as ET
from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
from typing import Any

from ._utils import (
    HTML_SKIP_TAGS,
    WS_RE,
    UpstreamError,
    clamp_limit,
    clean_str,
    format_error_dict,
    gather_catching_exceptions,
    strip_html,
)
from .http_client import HttpClient

ATM_ALERT_BASE_URL = "https://alert.atm.it"
ATM_HOME_URL = "https://www.atm.it/it/Pagine/default.aspx"
ATM_HOME_URL_EN = "https://www.atm.it/en/Pages/default.aspx"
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
_VOID_TAGS = frozenset(
    {
        "area",
        "base",
        "br",
        "col",
        "embed",
        "hr",
        "img",
        "input",
        "link",
        "meta",
        "param",
        "source",
        "track",
        "wbr",
    }
)
_ANCESTOR_BOUNDARY_TAGS = frozenset(
    {
        "td",
        "th",
        "tr",
        "table",
        "div",
        "li",
        "p",
        "section",
        "article",
        "main",
        "body",
        "html",
    }
)
_METRO_BLOCK_TAGS = frozenset({"p", "div", "li", "tr", "td", "th", "br"})
_AUTOGUIDOVIE_LABEL_RE = re.compile(r"(?<=\S)(CATEGORIA:|DATA INIZIO:|DATA FINE:)")
_FORBIDDEN_XML_DECL_RE = re.compile(r"<!(?:DOCTYPE|ENTITY)", re.IGNORECASE)
_XML_PROLOG_WS_RE = re.compile(r"\s+")
_XML_PI_RE = re.compile(r"<\?.*?\?>", re.DOTALL)
_XML_COMMENT_RE = re.compile(r"<!--.*?-->", re.DOTALL)
_XML_ROOT_START_RE = re.compile(r"<[A-Za-z_]")


def _normalize_lang(lang: str) -> str:
    if not isinstance(lang, str):
        raise ValueError(f"Unsupported language: {lang!r}. Valid languages: 'it', 'en'.")
    norm_lang = lang.strip().lower() or "it"
    if norm_lang not in ("it", "en"):
        raise ValueError(f"Unsupported language: {lang!r}. Valid languages: 'it', 'en'.")
    return norm_lang


def _validate_selection(
    values: Any,
    valid_set: Collection[str],
    param_name: str,
    *,
    item_label: str | None = None,
) -> list[str]:
    valid_list = ", ".join(valid_set)
    if isinstance(values, (str, bytes, bytearray)) or not isinstance(values, Iterable):
        raise ValueError(
            f"{param_name} must be a list of strings, not {type(values).__name__}. Valid {param_name}: {valid_list}."
        )
    selected: list[str] = []
    seen: set[str] = set()
    invalid: list[str] = []
    for raw_item in values:
        item = raw_item.strip().lower() if isinstance(raw_item, str) else ""
        if item not in valid_set:
            invalid.append(str(raw_item))
        elif item not in seen:
            seen.add(item)
            selected.append(item)
    if invalid:
        label = item_label or param_name
        raise ValueError(f"Unknown {label}: {', '.join(invalid)}. Valid {param_name}: {valid_list}.")
    if not selected:
        raise ValueError(f"{param_name} must not be empty. Valid {param_name}: {valid_list}.")
    return selected


class _AtmMetroStatusParser(HTMLParser):
    """Parse ATM homepage HTML elements with id M1_Stato..M5_Stato (exact or ASP.NET prefixed)."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._skip_depth = 0
        self._active_line: str | None = None
        self._tag_stack: list[str] = []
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
        return WS_RE.sub(" ", "".join(parts)).strip()

    def _finish_active(self) -> None:
        if self._active_line is not None:
            line = self._active_line
            text = self._clean_buffer(self._buffers[line])
            if text:
                self._captured[line] = text
            self._active_line = None
            self._tag_stack = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        t = tag.lower()
        if t in HTML_SKIP_TAGS:
            self._skip_depth += 1
            return
        if self._skip_depth > 0:
            return

        attr_map = {k.lower(): v for k, v in attrs}
        matched = self._match_metro_line(attr_map.get("id"))

        if self._active_line is not None:
            is_implicit_boundary = (
                (matched is not None and t not in _VOID_TAGS and matched != self._active_line)
                or (t in ("td", "th", "tr") and "table" not in self._tag_stack)
                or (
                    len(self._tag_stack) == 1
                    and ((self._tag_stack[0] == "li" and t == "li") or (self._tag_stack[0] == "p" and t == "p"))
                )
            )
            if is_implicit_boundary:
                self._finish_active()
            else:
                if t in _METRO_BLOCK_TAGS:
                    self._buffers[self._active_line].append(" ")
                if t not in _VOID_TAGS:
                    self._tag_stack.append(t)
                return

        if matched is not None and t not in _VOID_TAGS and matched not in self._captured:
            self._active_line = matched
            self._tag_stack = [t]
            self._buffers[matched] = []

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if self._skip_depth > 0:
            return
        if self._active_line is not None and tag.lower() in _METRO_BLOCK_TAGS:
            self._buffers[self._active_line].append(" ")

    def handle_endtag(self, tag: str) -> None:
        t = tag.lower()
        if t in HTML_SKIP_TAGS:
            self._skip_depth = max(0, self._skip_depth - 1)
            return
        if self._skip_depth > 0:
            return
        if t in _VOID_TAGS:
            return
        if self._active_line is not None:
            if t in self._tag_stack:
                for idx in range(len(self._tag_stack) - 1, -1, -1):
                    if self._tag_stack[idx] == t:
                        del self._tag_stack[idx:]
                        break
                if not self._tag_stack:
                    self._finish_active()
                elif t in _METRO_BLOCK_TAGS:
                    self._buffers[self._active_line].append(" ")
            elif t in _ANCESTOR_BOUNDARY_TAGS:
                self._finish_active()

    def handle_data(self, data: str) -> None:
        if self._skip_depth == 0 and self._active_line is not None:
            self._buffers[self._active_line].append(data)

    def get_status(self) -> dict[str, str]:
        result: dict[str, str] = {}
        for line in _METRO_LINES:
            text = self._captured.get(line) or self._clean_buffer(self._buffers[line])
            result[line] = text or "unknown"
        return result


def parse_atm_metro_status(html_text: str) -> dict[str, str]:
    """Extract live status for ATM Metro M1-M5, falling back gracefully to 'unknown'."""
    if not html_text:
        return dict.fromkeys(_METRO_LINES, "unknown")
    parser = _AtmMetroStatusParser()
    parser.feed(html_text)
    parser.close()
    return parser.get_status()


def _local_tag(tag: str) -> str:
    if "}" in tag:
        return tag.rsplit("}", 1)[1].lower()
    return tag.lower()


def _element_inner_html(elem: ET.Element) -> str:
    if len(elem) > 0:
        head = html.escape(elem.text, quote=False) if elem.text else ""
        return head + "".join(ET.tostring(sub, encoding="unicode") for sub in elem)
    return elem.text or ""


def _check_xml_prolog(trimmed: str, *, source: str) -> None:
    """Reject DOCTYPE/ENTITY declarations strictly within the XML prolog before the root element."""
    pos = 0
    length = len(trimmed)
    while pos < length:
        if ws_match := _XML_PROLOG_WS_RE.match(trimmed, pos):
            pos = ws_match.end()
            continue
        if trimmed.startswith("<?", pos):
            pi_match = _XML_PI_RE.match(trimmed, pos)
            if pi_match is None:
                return
            pos = pi_match.end()
            continue
        if trimmed.startswith("<!--", pos):
            comment_match = _XML_COMMENT_RE.match(trimmed, pos)
            if comment_match is None:
                return
            pos = comment_match.end()
            continue
        if _XML_ROOT_START_RE.match(trimmed, pos):
            return
        if _FORBIDDEN_XML_DECL_RE.match(trimmed, pos):
            raise UpstreamError(
                source=source,
                message="Rejected XML feed containing DOCTYPE or ENTITY declaration.",
            )
        next_lt = trimmed.find("<", pos + 1)
        if next_lt == -1:
            return
        pos = next_lt


def _extract_rss_link(
    child: ET.Element,
    *,
    child_tag: str,
    text: str,
    link: str,
    fallback_link: str,
) -> tuple[str, str]:
    if child_tag == "link":
        candidate_link = (child.attrib.get("href") or "").strip() or text
        if candidate_link:
            rel = (child.attrib.get("rel") or "").strip().lower()
            if not link and rel in ("", "alternate"):
                return candidate_link, fallback_link
            if not fallback_link:
                return link, candidate_link
    elif child_tag == "guid" and not fallback_link:
        is_permalink = (child.attrib.get("isPermaLink") or "").strip().lower()
        if is_permalink != "false" and text.lower().startswith(("http://", "https://")):
            return link, text
    return link, fallback_link


def _parse_rss_item(elem: ET.Element, *, include_lines: bool) -> dict[str, Any] | None:
    title = ""
    description = ""
    encoded_content = ""
    link = ""
    fallback_link = ""
    pub_date = ""
    updated = ""
    lines: list[str] = []
    seen_lines: set[str] = set()

    for child in elem:
        child_tag = _local_tag(child.tag)
        text = (child.text or "").strip()
        if child_tag == "title" and not title:
            title = strip_html(_element_inner_html(child))
        elif child_tag in ("description", "summary", "content") and not description:
            description = strip_html(_element_inner_html(child))
        elif child_tag == "encoded" and not encoded_content:
            encoded_content = strip_html(_element_inner_html(child))
        elif child_tag in ("link", "guid"):
            link, fallback_link = _extract_rss_link(
                child,
                child_tag=child_tag,
                text=text,
                link=link,
                fallback_link=fallback_link,
            )
        elif child_tag in ("pubdate", "date", "published") and not pub_date:
            pub_date = text
        elif child_tag == "updated" and not updated:
            updated = text
        elif child_tag == "linea" and text and text not in seen_lines:
            seen_lines.add(text)
            lines.append(text)

    final_description = description or encoded_content
    final_link = link or fallback_link
    if not title and not final_description and not final_link:
        return None

    entry: dict[str, Any] = {
        "title": title,
        "description": final_description,
        "link": final_link,
        "pub_date": pub_date or updated,
    }
    if include_lines or lines:
        entry["lines"] = lines
    return entry


def parse_rss(
    xml_text: str,
    *,
    source: str,
    limit: int | None = 10,
    include_lines: bool = False,
) -> list[dict[str, Any]]:
    """Parse an RSS/RDF/Atom XML feed safely, stripping HTML and preserving Autoguidovie <linea> tags."""
    trimmed = xml_text.lstrip("\ufeff").strip()
    if not trimmed:
        raise UpstreamError(source=source, message="Empty RSS XML response.")

    _check_xml_prolog(trimmed, source=source)

    # DOCTYPE/ENTITY declarations in the XML prolog are rejected above; Python 3.11+ Expat disables external entities.
    try:
        root = ET.fromstring(trimmed)
    except ET.ParseError as exc:
        raise UpstreamError(
            source=source,
            message=f"Failed to parse RSS XML: {exc}",
        ) from exc

    root_tag = _local_tag(root.tag)
    if root_tag not in {"rss", "rdf", "feed"}:
        raise UpstreamError(
            source=source,
            message=f"Unexpected XML root element <{root_tag}> (expected RSS, RDF, or Atom feed).",
        )

    effective_limit = clamp_limit(limit, default=10, max_limit=100) if limit is not None else None
    target_tag = "entry" if root_tag == "feed" else "item"
    items: list[dict[str, Any]] = []

    for elem in root.iter():
        if _local_tag(elem.tag) != target_tag:
            continue
        entry = _parse_rss_item(elem, include_lines=include_lines)
        if entry is None:
            continue
        items.append(entry)
        if effective_limit is not None and len(items) >= effective_limit:
            break

    return items


def _parse_rss_pub_date(pub_date: str | None) -> float | None:
    """Parse an RFC 2822 or ISO-8601 RSS pubDate into a UTC POSIX timestamp, else None."""
    if not pub_date or not pub_date.strip():
        return None
    raw = pub_date.strip()
    dt: datetime | None = None
    try:
        dt = parsedate_to_datetime(raw)
    except (TypeError, ValueError, IndexError, OverflowError):
        dt = None
    if dt is None:
        try:
            dt = datetime.fromisoformat(raw)
        except (TypeError, ValueError, OverflowError):
            return None
    try:
        dt = dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
        return dt.timestamp()
    except (TypeError, ValueError, IndexError, OverflowError, OSError):
        return None


def _parse_atm_alert_payload(payload: Any) -> dict[str, Any] | list[dict[str, Any]] | None:
    def _clean_one(obj: Mapping[str, Any]) -> dict[str, Any] | None:
        title = strip_html(clean_str(obj.get("alert_title")))
        text = strip_html(clean_str(obj.get("alert_text")))
        alert_id = obj.get("id")
        id_empty_or_zero = (
            alert_id is None
            or alert_id is False
            or alert_id == 0
            or (isinstance(alert_id, str) and alert_id.strip() in ("", "0"))
        )
        if not title and not text and id_empty_or_zero:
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
        return cleaned or None
    return None


def _validate_atm_alert_payload(payload: Any) -> None:
    if payload is not None and not isinstance(payload, (Mapping, list)):
        raise UpstreamError(
            source="atm:alert",
            message=f"Unexpected ATM alert JSON payload type: {type(payload).__name__}.",
        )


def _validate_atm_metro_html(text: str) -> None:
    stripped = text.strip()
    if not stripped:
        raise UpstreamError(
            source="atm:metro_status",
            message="Empty HTML response from ATM homepage.",
        )
    if "<" not in stripped:
        raise UpstreamError(
            source="atm:metro_status",
            message="Unexpected non-HTML response from ATM homepage.",
        )


def _validate_rss_text(text: str, *, source: str) -> None:
    parse_rss(text, source=source, limit=1)


def _make_rss_validator(source: str) -> Callable[[str], None]:
    def _validate(text: str) -> None:
        _validate_rss_text(text, source=source)

    return _validate


def _validate_navigazione_laghi_payload(payload: Any) -> None:
    if not isinstance(payload, list):
        raise UpstreamError(
            source="navigazione_laghi",
            message="Unexpected non-list JSON response from Navigazione Laghi WP REST API.",
        )


def _normalize_source_outcome(
    src: str,
    outcome: Any,
    *,
    effective_limit: int,
    errors: list[dict[str, Any]],
) -> Any | None:
    if isinstance(outcome, Exception):
        errors.append(format_error_dict(outcome, default_source=src))
        return None
    if not isinstance(outcome, Mapping):
        return outcome

    cleaned = dict(outcome)
    sub_errors = cleaned.pop("errors", None)
    if isinstance(sub_errors, list) and sub_errors:
        errors.extend(sub_errors)

    if src == "trenord":
        raw_direttrici = cleaned.get("direttrici")
        if isinstance(raw_direttrici, list):
            total_alerted = len(raw_direttrici)
            capped = raw_direttrici[:effective_limit]
            cleaned["count"] = len(capped)
            cleaned["total_alerted_direttrici"] = total_alerted
            cleaned["direttrici"] = capped
    return cleaned


class AlertsClient:
    """Client for ATM status/alerts, Autoguidovie RSS, Navigazione Laghi, and unified Lombardia alerts."""

    def __init__(
        self,
        http: HttpClient,
        *,
        get_trenord_alerts: Callable[..., Awaitable[dict[str, Any]]] | None = None,
        get_muoversi_notices: Callable[..., Awaitable[dict[str, Any]]] | None = None,
    ) -> None:
        self._http = http
        self._get_trenord_alerts = get_trenord_alerts
        self._get_muoversi_notices = get_muoversi_notices

    async def get_atm_status(self, *, lang: str = "it", limit: int = 10) -> dict[str, Any]:
        """Fetch ATM live alert banner, Metro M1-M5 status, and Infomobilità RSS concurrently."""
        norm_lang = _normalize_lang(lang)
        effective_limit = clamp_limit(limit, default=10, max_limit=100)

        metro_url = ATM_HOME_URL_EN if norm_lang == "en" else ATM_HOME_URL

        alert_res, metro_res, rss_res = await gather_catching_exceptions(
            self._http.get_json(
                f"{ATM_ALERT_BASE_URL}/{norm_lang}",
                source="atm:alert",
                cache_ttl=60.0,
                validator=_validate_atm_alert_payload,
            ),
            self._http.get_text(
                metro_url,
                source="atm:metro_status",
                cache_ttl=60.0,
                validator=_validate_atm_metro_html,
            ),
            self._http.get_text(
                ATM_INFOMOBILITY_RSS_URL,
                source="atm:rss",
                cache_ttl=300.0,
                validator=_make_rss_validator("atm:rss"),
            ),
        )

        errors: list[dict[str, Any]] = []

        service_alert: dict[str, Any] | list[dict[str, Any]] | None = None
        if isinstance(alert_res, Exception):
            errors.append(format_error_dict(alert_res, default_source="atm:alert"))
        elif alert_res is not None and not isinstance(alert_res, (Mapping, list)):
            errors.append(
                {
                    "source": "atm:alert",
                    "error": f"Unexpected ATM alert JSON payload type: {type(alert_res).__name__}.",
                }
            )
        else:
            service_alert = _parse_atm_alert_payload(alert_res)

        if isinstance(metro_res, Exception):
            metro_status = dict.fromkeys(_METRO_LINES, "unknown")
            errors.append(format_error_dict(metro_res, default_source="atm:metro_status"))
        else:
            metro_status = parse_atm_metro_status(metro_res)

        infomobility_news: list[dict[str, Any]] = []
        if isinstance(rss_res, Exception):
            errors.append(format_error_dict(rss_res, default_source="atm:rss"))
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
        effective_limit = clamp_limit(limit, default=10, max_limit=100)

        if areas is None:
            selected_areas = list(AUTOGUIDOVIE_RSS_FEEDS.keys())
        else:
            selected_areas = _validate_selection(
                areas,
                AUTOGUIDOVIE_RSS_FEEDS,
                "areas",
                item_label="Autoguidovie area(s)",
            )

        responses = await gather_catching_exceptions(
            *(
                self._http.get_text(
                    AUTOGUIDOVIE_RSS_FEEDS[area],
                    source=f"autoguidovie:{area}",
                    cache_ttl=300.0,
                    validator=_make_rss_validator(f"autoguidovie:{area}"),
                )
                for area in selected_areas
            )
        )

        sortable_alerts: list[tuple[tuple[bool, float, int, int], dict[str, Any]]] = []
        errors: list[dict[str, Any]] = []

        for area_idx, (area, resp) in enumerate(zip(selected_areas, responses, strict=True)):
            source_name = f"autoguidovie:{area}"
            if isinstance(resp, Exception):
                errors.append(format_error_dict(resp, default_source=source_name))
                continue
            try:
                parsed = parse_rss(resp, source=source_name, limit=None, include_lines=True)
            except UpstreamError as exc:
                errors.append(exc.to_dict())
                continue
            ts_counts: dict[float | None, int] = {}
            for item in parsed:
                item["area"] = area
                desc = item.get("description")
                if isinstance(desc, str) and desc:
                    item["description"] = _AUTOGUIDOVIE_LABEL_RE.sub(r" \1", desc)
                ts = _parse_rss_pub_date(item.get("pub_date"))
                occ_idx = ts_counts.get(ts, 0)
                ts_counts[ts] = occ_idx + 1
                sort_key = (ts is None, -(ts or 0.0), occ_idx, area_idx)
                sortable_alerts.append((sort_key, item))

        sortable_alerts.sort(key=lambda entry: entry[0])
        all_alerts = [item for _, item in sortable_alerts]
        alerts = all_alerts[:effective_limit]

        return {
            "source": "autoguidovie",
            "areas": selected_areas,
            "alerts": alerts,
            "count": len(alerts),
            "total_matched": len(all_alerts),
            "errors": errors,
        }

    async def get_navigazione_laghi_alerts(self, *, limit: int = 10) -> dict[str, Any]:
        """Fetch Navigazione Laghi (Como, Maggiore, Garda) service alerts via WordPress REST API."""
        effective_limit = clamp_limit(limit, default=10, max_limit=100)
        payload = await self._http.get_json(
            NAVIGAZIONE_LAGHI_ALERTS_URL,
            source="navigazione_laghi",
            params={"per_page": effective_limit},
            cache_ttl=300.0,
            validator=_validate_navigazione_laghi_payload,
        )
        _validate_navigazione_laghi_payload(payload)

        all_alerts: list[dict[str, Any]] = []
        for post in payload:
            if not isinstance(post, Mapping):
                continue
            title_obj = post.get("title")
            excerpt_obj = post.get("excerpt")
            content_obj = post.get("content")
            title_raw = title_obj.get("rendered") if isinstance(title_obj, Mapping) else title_obj
            excerpt_raw = excerpt_obj.get("rendered") if isinstance(excerpt_obj, Mapping) else excerpt_obj
            content_raw = content_obj.get("rendered") if isinstance(content_obj, Mapping) else content_obj

            all_alerts.append(
                {
                    "id": post.get("id"),
                    "date": post.get("date"),
                    "link": post.get("link"),
                    "title": strip_html(clean_str(title_raw)),
                    "excerpt": strip_html(clean_str(excerpt_raw)),
                    "content": strip_html(clean_str(content_raw)),
                }
            )

        alerts = all_alerts[:effective_limit]
        return {
            "source": "navigazione_laghi",
            "alerts": alerts,
            "count": len(alerts),
            "total_matched": len(all_alerts),
        }

    def _select_alert_sources(self, sources: list[str] | None) -> list[str]:
        if sources is None:
            selected: list[str] = ["atm"]
            if self._get_trenord_alerts is not None:
                selected.append("trenord")
            selected.extend(["autoguidovie", "navigazione_laghi"])
            if self._get_muoversi_notices is not None:
                selected.append("muoversi")
            return selected
        return _validate_selection(
            sources,
            VALID_ALERT_SOURCES,
            "sources",
            item_label="alert source(s)",
        )

    def _build_source_task(
        self,
        src: str,
        *,
        norm_lang: str,
        effective_limit: int,
    ) -> tuple[Awaitable[dict[str, Any]] | None, dict[str, Any] | None]:
        if src == "atm":
            return self.get_atm_status(lang=norm_lang, limit=effective_limit), None
        if src == "autoguidovie":
            return self.get_autoguidovie_alerts(limit=effective_limit), None
        if src == "navigazione_laghi":
            return self.get_navigazione_laghi_alerts(limit=effective_limit), None
        if src == "trenord":
            if self._get_trenord_alerts is None:
                return None, {
                    "source": "trenord",
                    "error": "Trenord alerts provider is not configured on AlertsClient.",
                }
            return self._get_trenord_alerts(alerts_only=True, news_limit=min(20, effective_limit)), None
        if self._get_muoversi_notices is None:
            return None, {
                "source": "muoversi",
                "error": "Muoversi notices provider is not configured on AlertsClient.",
            }
        return self._get_muoversi_notices(limit=effective_limit), None

    async def get_lombardia_alerts(
        self,
        *,
        sources: list[str] | None = None,
        lang: str = "it",
        limit_per_source: int = 10,
    ) -> dict[str, Any]:
        """Aggregate alerts concurrently across selected Lombardia transit sources."""
        norm_lang = _normalize_lang(lang)
        effective_limit = clamp_limit(limit_per_source, default=10, max_limit=100)
        selected = self._select_alert_sources(sources)

        tasks: list[tuple[str, Awaitable[dict[str, Any]]]] = []
        errors: list[dict[str, Any]] = []

        for src in selected:
            coro, config_error = self._build_source_task(
                src,
                norm_lang=norm_lang,
                effective_limit=effective_limit,
            )
            if config_error is not None:
                errors.append(config_error)
            elif coro is not None:
                tasks.append((src, coro))

        raw_results = await gather_catching_exceptions(*(coro for _, coro in tasks))

        results_by_source: dict[str, Any] = {}
        for (src, _), outcome in zip(tasks, raw_results, strict=True):
            normalized = _normalize_source_outcome(
                src,
                outcome,
                effective_limit=effective_limit,
                errors=errors,
            )
            if normalized is not None:
                results_by_source[src] = normalized

        return {
            "sources_requested": selected,
            "lang": norm_lang,
            "results": results_by_source,
            "errors": errors,
        }


__all__ = [
    "ATM_ALERT_BASE_URL",
    "ATM_HOME_URL",
    "ATM_HOME_URL_EN",
    "ATM_INFOMOBILITY_RSS_URL",
    "AUTOGUIDOVIE_RSS_FEEDS",
    "NAVIGAZIONE_LAGHI_ALERTS_URL",
    "VALID_ALERT_SOURCES",
    "AlertsClient",
    "parse_atm_metro_status",
    "parse_rss",
    "strip_html",
]
