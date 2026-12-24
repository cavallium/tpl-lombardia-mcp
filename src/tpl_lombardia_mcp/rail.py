"""Rail clients for ViaggiaTreno (RFI/Trenord/FNM), Trenord public JSON, and LeFrecce BFF."""

from __future__ import annotations

import asyncio
import html
import re
from datetime import datetime
from html.parser import HTMLParser
from typing import Any
from urllib.parse import quote

from .config import ROME_TZ
from .http_client import HttpClient, UpstreamError, fold_text, rome_now

VIAGGIATRENO_BASE = "https://www.viaggiatreno.it/infomobilita/resteasy/viaggiatreno"
TRENORD_DIRETTRICI_URL = "https://www.trenord.it/mgmt/store-management-api/mia/direttrici/"
TRENORD_STATIONS_URL = "https://www.trenord.it/store-api/stations"
LEFRECCE_BASE = "https://www.lefrecce.it/Channels.Website.BFF.WEB/website"

_ENGLISH_WEEKDAYS = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")
_ENGLISH_MONTHS = ("", "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")

_STATION_CODE_RE = re.compile(r"^S\d{4,6}$", re.IGNORECASE)
_MERGED_STATIONS_CACHE_KEY = "rail:lombardia_merged_stations"
_MERGED_STATIONS_TTL = 21600.0  # 6 hours
_DEGRADED_STATIONS_TTL = 300.0  # 5 minutes if ViaggiaTreno or Trenord degraded
_VIAGGIATRENO_403_HINT = (
    "ViaggiaTreno temporarily blocked this request (HTTP 403 / Akamai rate-limiting or IP block). "
    "Try working alternatives: plan_rail_trip (LeFrecce live itineraries & fares), "
    "get_trenord_direttrici (Trenord line status & alerts), "
    "gtfs_stop_ephemeris(feed_id='trenord') (scheduled rail departures), "
    "or get_lombardia_stop_timetable (Muoversi in Lombardia)."
)


def _with_viaggiatreno_403_hint(exc: UpstreamError) -> UpstreamError:
    if exc.status_code == 403 and not exc.hint:
        return UpstreamError(
            source=exc.source,
            message=exc.message,
            status_code=exc.status_code,
            hint=_VIAGGIATRENO_403_HINT,
        )
    return exc


class _TextHTMLStripper(HTMLParser):
    """Minimal safe HTML-to-text stripper that skips <script> and <style> content."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=False)
        self._parts: list[str] = []
        self._skip_depth = 0

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        lowered = tag.lower()
        if lowered in ("script", "style"):
            self._skip_depth += 1
        elif self._skip_depth == 0 and lowered in ("br", "p", "div", "li", "tr"):
            self._parts.append(" ")

    def handle_endtag(self, tag: str) -> None:
        lowered = tag.lower()
        if lowered in ("script", "style") and self._skip_depth > 0:
            self._skip_depth -= 1
        elif self._skip_depth == 0 and lowered in ("p", "div", "li", "tr"):
            self._parts.append(" ")

    def handle_data(self, data: str) -> None:
        if self._skip_depth == 0:
            self._parts.append(data)

    def handle_entityref(self, name: str) -> None:
        if self._skip_depth == 0:
            self._parts.append(html.unescape(f"&{name};"))

    def handle_charref(self, name: str) -> None:
        if self._skip_depth == 0:
            self._parts.append(html.unescape(f"&#{name};"))

    def get_text(self) -> str:
        raw = html.unescape("".join(self._parts))
        return " ".join(raw.split())


def _strip_html(raw: str) -> str:
    if not raw:
        return ""
    parser = _TextHTMLStripper()
    parser.feed(raw)
    parser.close()
    return parser.get_text()


def format_viaggiatreno_date(dt: datetime) -> str:
    """Format a datetime as a locale-independent URL-encoded ViaggiaTreno JS Date string.

    Uses hardcoded English weekday/month tuples and DST-aware Europe/Rome UTC offset
    (+0100 in CET, +0200 in CEST) so it never breaks under non-English OS locales.
    """
    localized = dt.replace(tzinfo=ROME_TZ) if dt.tzinfo is None else dt.astimezone(ROME_TZ)
    offset = localized.utcoffset()
    total_minutes = int(offset.total_seconds() // 60) if offset is not None else 0
    sign = "+" if total_minutes >= 0 else "-"
    abs_minutes = abs(total_minutes)
    off_hours, off_mins = divmod(abs_minutes, 60)
    offset_str = f"{sign}{off_hours:02d}{off_mins:02d}"

    weekday = _ENGLISH_WEEKDAYS[localized.weekday()]
    month = _ENGLISH_MONTHS[localized.month]
    formatted = (
        f"{weekday} {month} {localized.day:02d} {localized.year:04d} "
        f"{localized.hour:02d}:{localized.minute:02d}:{localized.second:02d} GMT{offset_str}"
    )
    return quote(formatted, safe="")


def _to_float(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed != 0.0 else None


def _epoch_ms_to_hhmm(ms: Any) -> str | None:
    if ms is None or ms == "":
        return None
    try:
        ts = int(ms) / 1000.0
    except (TypeError, ValueError):
        return None
    if ts <= 0:
        return None
    return datetime.fromtimestamp(ts, tz=ROME_TZ).strftime("%H:%M")


def _clean_str(value: Any) -> str:
    if value is None:
        return ""
    return str(value).strip()


def _extract_category(item: dict[str, Any]) -> str:
    return _clean_str(item.get("categoria")) or _clean_str(item.get("categoriaDescrizione"))


def _build_status_note(provvedimento: Any, subtitle: Any) -> str | None:
    notes: list[str] = []
    if provvedimento in (1, 3):
        notes.append("Cancelled")
    elif provvedimento == 2:
        notes.append("Partially cancelled")
    sub = _clean_str(subtitle)
    if sub:
        notes.append(sub)
    return " - ".join(notes) if notes else None


def _parse_date_time_rome(date_str: str | None, time_str: str | None) -> datetime:
    now = rome_now()
    if date_str is not None and date_str.strip():
        raw_date = date_str.strip()
        parsed_date = None
        for fmt in ("%Y-%m-%d", "%d/%m/%Y"):
            try:
                parsed_date = datetime.strptime(raw_date, fmt).date()
                break
            except ValueError:
                continue
        if parsed_date is None:
            raise ValueError(f"Invalid date {date_str!r}; expected YYYY-MM-DD or DD/MM/YYYY.")
    else:
        parsed_date = now.date()

    if time_str is not None and time_str.strip():
        raw_time = time_str.strip()
        parsed_time = None
        for fmt in ("%H:%M", "%H:%M:%S"):
            try:
                parsed_time = datetime.strptime(raw_time, fmt).time()
                break
            except ValueError:
                continue
        if parsed_time is None:
            raise ValueError(f"Invalid time {time_str!r}; expected HH:MM or HH:MM:SS.")
    else:
        parsed_time = now.time().replace(second=0, microsecond=0)

    return datetime.combine(parsed_date, parsed_time, tzinfo=ROME_TZ)


def _format_lefrecce_iso(dt: datetime) -> str:
    localized = dt.replace(tzinfo=ROME_TZ) if dt.tzinfo is None else dt.astimezone(ROME_TZ)
    offset = localized.utcoffset()
    total_minutes = int(offset.total_seconds() // 60) if offset is not None else 0
    sign = "+" if total_minutes >= 0 else "-"
    off_hours, off_mins = divmod(abs(total_minutes), 60)
    return (
        f"{localized.year:04d}-{localized.month:02d}-{localized.day:02d}"
        f"T{localized.hour:02d}:{localized.minute:02d}:{localized.second:02d}.000"
        f"{sign}{off_hours:02d}:{off_mins:02d}"
    )


def _parse_train_autocomplete(raw_text: str) -> list[dict[str, str]]:
    """Parse ViaggiaTreno autocomplete lines preserving MIDNIGHT_EPOCH_MS verbatim."""
    candidates: list[dict[str, str]] = []
    for line in raw_text.splitlines():
        stripped = line.strip()
        if not stripped or "|" not in stripped:
            continue
        label, meta = stripped.split("|", 1)
        parts = meta.strip().rsplit("-", 2)
        if len(parts) != 3:
            continue
        train_num, orig_id, midnight_ms = (p.strip() for p in parts)
        if not train_num or not orig_id or not midnight_ms:
            continue
        candidates.append(
            {
                "label": label.strip(),
                "train_number": train_num,
                "origin_id": orig_id.upper(),
                "midnight_ms": midnight_ms,
            }
        )
    return candidates


class RailClient:
    """Async client for Italian & Lombardia rail APIs (ViaggiaTreno, Trenord, LeFrecce)."""

    VIAGGIATRENO_BASE = VIAGGIATRENO_BASE
    TRENORD_DIRETTRICI_URL = TRENORD_DIRETTRICI_URL
    TRENORD_STATIONS_URL = TRENORD_STATIONS_URL
    LEFRECCE_BASE = LEFRECCE_BASE

    def __init__(self, http: HttpClient) -> None:
        self._http = http

    def _trenord_headers(self) -> dict[str, str]:
        return {
            "Accept": "application/json,*/*",
            "User-Agent": self._http.config.user_agent,
        }

    async def _get_lombardia_registry(self) -> tuple[list[dict[str, Any]], str, str | None]:
        cached = self._http.cache.get(_MERGED_STATIONS_CACHE_KEY)
        if cached is not None:
            return cached

        vt_task = self._http.get_json(
            f"{VIAGGIATRENO_BASE}/elencoStazioni/1",
            source="viaggiatreno",
            cache_ttl=_MERGED_STATIONS_TTL,
        )
        tn_task = self._http.get_json(
            TRENORD_STATIONS_URL,
            source="trenord",
            headers=self._trenord_headers(),
            cache_ttl=_MERGED_STATIONS_TTL,
        )
        vt_res, tn_res = await asyncio.gather(vt_task, tn_task, return_exceptions=True)
        for res in (vt_res, tn_res):
            if isinstance(res, BaseException) and not isinstance(res, Exception):
                raise res

        vt_list: list[dict[str, Any]] | None = None
        vt_error: str | None = None
        vt_status: int | None = None
        if isinstance(vt_res, Exception):
            vt_error = str(vt_res)
            if isinstance(vt_res, UpstreamError):
                vt_status = vt_res.status_code
        elif isinstance(vt_res, list):
            vt_list = vt_res
        else:
            vt_error = "Unexpected non-list payload from ViaggiaTreno /elencoStazioni/1."

        trenord_list: list[dict[str, Any]] | None = None
        tn_error: str | None = None
        if isinstance(tn_res, Exception):
            tn_error = str(tn_res)
        elif isinstance(tn_res, list):
            trenord_list = tn_res
        else:
            tn_error = "Unexpected non-list payload from Trenord /store-api/stations."

        if vt_list is None and trenord_list is None:
            hint = _VIAGGIATRENO_403_HINT if vt_status == 403 else None
            raise UpstreamError(
                source="viaggiatreno+trenord",
                message=(
                    "Failed to load Lombardia rail stations from both ViaggiaTreno and Trenord "
                    f"(ViaggiaTreno: {vt_error}; Trenord: {tn_error})."
                ),
                status_code=vt_status,
                hint=hint,
            )

        warning: str | None = None
        if vt_list is not None and trenord_list is not None:
            registry_source = "viaggiatreno+trenord"
        elif vt_list is not None:
            registry_source = "viaggiatreno"
            warning = (
                "Trenord stations endpoint unavailable; showing ViaggiaTreno Lombardia stations only."
                if isinstance(tn_res, Exception)
                else "Trenord stations endpoint returned an unexpected format; degraded to ViaggiaTreno."
            )
        else:
            registry_source = "trenord"
            if vt_status == 403:
                warning = (
                    "ViaggiaTreno stations endpoint unavailable (HTTP 403 / temporary Akamai block); "
                    "showing Trenord stations registry only."
                )
            elif isinstance(vt_res, Exception):
                warning = (
                    "ViaggiaTreno stations endpoint unavailable; showing Trenord stations registry only."
                )
            else:
                warning = (
                    "ViaggiaTreno stations endpoint returned an unexpected format; "
                    "showing Trenord stations registry only."
                )

        merged_by_code: dict[str, dict[str, Any]] = {}
        extra_without_code: list[dict[str, Any]] = []

        for item in vt_list or []:
            if not isinstance(item, dict):
                continue
            localita = item.get("localita") if isinstance(item.get("localita"), dict) else {}
            code = _clean_str(item.get("codiceStazione") or localita.get("id")).upper()
            if not code:
                continue
            name = _clean_str(
                localita.get("nomeLungo") or localita.get("nomeBreve") or localita.get("label") or code
            )
            short_name = _clean_str(localita.get("nomeBreve")) or None
            merged_by_code[code] = {
                "station_id": code,
                "name": name,
                "short_name": short_name,
                "lat": _to_float(item.get("lat")),
                "lon": _to_float(item.get("lon")),
                "municipality": None,
                "province": None,
                "region": "Lombardia",
                "direttrici": [],
                "tariff_zone": None,
                "sources": ["viaggiatreno"],
            }

        for item in trenord_list or []:
            if not isinstance(item, dict):
                continue
            code = _clean_str(item.get("CodiceMIR")).upper()
            name = _clean_str(item.get("NomeGeoStazioni") or item.get("Comune"))
            if not name and not code:
                continue

            coords = None
            loc = item.get("Location")
            if isinstance(loc, dict) and isinstance(loc.get("coordinates"), list) and len(loc["coordinates"]) >= 2:
                coords = loc["coordinates"]
            tn_lon = _to_float(coords[0]) if coords else None
            tn_lat = _to_float(coords[1]) if coords else None
            direttrici = [
                str(d).strip()
                for d in (item.get("Direttrici") or [])
                if str(d).strip()
            ]
            tariff_zone = _clean_str(item.get("tariff_zone")) or None
            municipality = _clean_str(item.get("Comune")) or None
            province = _clean_str(item.get("Prov")) or None
            region = _clean_str(item.get("Regione")) or None

            if code and code in merged_by_code:
                entry = merged_by_code[code]
                if tn_lat is not None:
                    entry["lat"] = tn_lat
                if tn_lon is not None:
                    entry["lon"] = tn_lon
                if municipality:
                    entry["municipality"] = municipality
                if province:
                    entry["province"] = province
                if region:
                    entry["region"] = region
                if direttrici:
                    entry["direttrici"] = direttrici
                if tariff_zone:
                    entry["tariff_zone"] = tariff_zone
                if "trenord" not in entry["sources"]:
                    entry["sources"].append("trenord")
            else:
                station_entry: dict[str, Any] = {
                    "station_id": code or None,
                    "name": name or code,
                    "short_name": None,
                    "lat": tn_lat,
                    "lon": tn_lon,
                    "municipality": municipality,
                    "province": province,
                    "region": region,
                    "direttrici": direttrici,
                    "tariff_zone": tariff_zone,
                    "sources": ["trenord"],
                }
                if code:
                    merged_by_code[code] = station_entry
                else:
                    extra_without_code.append(station_entry)

        stations = list(merged_by_code.values()) + extra_without_code
        result = (stations, registry_source, warning)
        ttl = _DEGRADED_STATIONS_TTL if warning else _MERGED_STATIONS_TTL
        self._http.cache.set(_MERGED_STATIONS_CACHE_KEY, result, ttl)
        return result

    async def search_stations(self, query: str, *, limit: int = 15) -> dict[str, Any]:
        """Search Lombardia (and fallback national) rail stations with accent-folded matching."""
        cleaned = query.strip()
        capped_limit = max(1, min(limit, 100))
        if not cleaned:
            return {
                "query": query,
                "source": "viaggiatreno+trenord",
                "count": 0,
                "stations": [],
            }

        stations, registry_source, warning = await self._get_lombardia_registry()
        q_fold = fold_text(cleaned)
        q_upper = cleaned.upper()

        scored: list[tuple[int, int, int, str, dict[str, Any]]] = []
        for st in stations:
            st_id = (st.get("station_id") or "").upper()
            name = st.get("name") or ""
            short_name = st.get("short_name") or ""
            municipality = st.get("municipality") or ""

            name_fold = fold_text(name)
            short_fold = fold_text(short_name)
            muni_fold = fold_text(municipality)

            rank: int | None = None
            if st_id and st_id == q_upper:
                rank = 0
            elif name_fold == q_fold or (short_fold and short_fold == q_fold):
                rank = 1
            elif name_fold.startswith(q_fold):
                rank = 2
            elif q_fold in name_fold or (short_fold and q_fold in short_fold):
                rank = 3
            elif muni_fold and q_fold in muni_fold:
                rank = 4

            if rank is not None:
                has_code_penalty = 0 if st_id else 1
                scored.append((rank, has_code_penalty, len(name_fold), name_fold, st))

        scored.sort(key=lambda item: (item[0], item[1], item[2], item[3]))
        matches = [self._project_station(item[4]) for item in scored[:capped_limit]]
        source = registry_source

        if not matches:
            fallback_url = f"{VIAGGIATRENO_BASE}/cercaStazione/{quote(cleaned, safe='')}"
            try:
                fallback_data = await self._http.get_json(
                    fallback_url,
                    source="viaggiatreno",
                    cache_ttl=3600.0,
                )
            except UpstreamError as exc:
                if registry_source == "trenord":
                    fallback_data = None
                else:
                    raise _with_viaggiatreno_403_hint(exc) from exc
            if isinstance(fallback_data, list):
                for raw in fallback_data[:capped_limit]:
                    if not isinstance(raw, dict):
                        continue
                    sid = _clean_str(raw.get("id")).upper() or None
                    sname = _clean_str(raw.get("nomeLungo") or raw.get("label") or raw.get("nomeBreve"))
                    if not sname and not sid:
                        continue
                    matches.append(
                        {
                            "station_id": sid,
                            "name": sname or sid,
                            "short_name": _clean_str(raw.get("nomeBreve")) or None,
                            "sources": ["viaggiatreno"],
                        }
                    )
                if matches:
                    source = "viaggiatreno"

        response: dict[str, Any] = {
            "query": cleaned,
            "source": source,
            "count": len(matches),
            "stations": matches,
        }
        if warning:
            response["warning"] = warning
        return response

    @staticmethod
    def _project_station(st: dict[str, Any]) -> dict[str, Any]:
        projected: dict[str, Any] = {
            "station_id": st.get("station_id"),
            "name": st.get("name"),
            "sources": list(st.get("sources") or []),
        }
        if st.get("short_name"):
            projected["short_name"] = st["short_name"]
        if st.get("lat") is not None and st.get("lon") is not None:
            projected["lat"] = st["lat"]
            projected["lon"] = st["lon"]
        if st.get("municipality"):
            projected["municipality"] = st["municipality"]
        if st.get("province"):
            projected["province"] = st["province"]
        if st.get("region"):
            projected["region"] = st["region"]
        if st.get("direttrici"):
            projected["direttrici"] = list(st["direttrici"])
        if st.get("tariff_zone"):
            projected["tariff_zone"] = st["tariff_zone"]
        return projected

    async def get_station_board(
        self,
        station: str,
        *,
        board_type: str = "departures",
        dt: datetime | None = None,
        limit: int = 20,
    ) -> dict[str, Any]:
        """Get live departures or arrivals board for a station (S-code or station name)."""
        kind = board_type.strip().lower()
        if kind not in ("departures", "arrivals"):
            raise ValueError(f"Invalid board_type {board_type!r}; expected 'departures' or 'arrivals'.")

        cleaned_station = station.strip()
        if not cleaned_station:
            raise ValueError("station must not be empty.")

        capped_limit = max(1, min(limit, 100))
        candidate_stations: list[dict[str, Any]] = []

        if _STATION_CODE_RE.match(cleaned_station):
            station_id = cleaned_station.upper()
            station_name = station_id
        else:
            search_res = await self.search_stations(cleaned_station, limit=10)
            coded_candidates = [s for s in search_res["stations"] if s.get("station_id")]
            if not coded_candidates:
                raise UpstreamError(
                    source="viaggiatreno",
                    message=f"No rail station found matching '{cleaned_station}'.",
                    hint="Use search_rail_stations or provide an S-code (e.g. S01700, S01066).",
                )
            top = coded_candidates[0]
            station_id = str(top["station_id"]).upper()
            station_name = str(top.get("name") or station_id)

            q_fold = fold_text(cleaned_station)
            top_fold = fold_text(station_name)
            is_exact = top_fold == q_fold
            has_prefix_sibling = any(
                fold_text(str(c.get("name") or "")).startswith(top_fold)
                for c in coded_candidates[1:]
            )
            if len(coded_candidates) > 1 and (not is_exact or has_prefix_sibling):
                candidate_stations = [
                    {
                        "station_id": c["station_id"],
                        "name": c["name"],
                        **({"municipality": c["municipality"]} if c.get("municipality") else {}),
                    }
                    for c in coded_candidates[:5]
                ]

        effective_dt = dt if dt is not None else rome_now()
        localized_dt = (
            effective_dt.replace(tzinfo=ROME_TZ)
            if effective_dt.tzinfo is None
            else effective_dt.astimezone(ROME_TZ)
        )
        encoded_dt = format_viaggiatreno_date(localized_dt)
        endpoint = "partenze" if kind == "departures" else "arrivi"

        try:
            raw_board = await self._http.get_json(
                f"{VIAGGIATRENO_BASE}/{endpoint}/{station_id}/{encoded_dt}",
                source="viaggiatreno",
                cache_ttl=20.0,
            )
        except UpstreamError as exc:
            raise _with_viaggiatreno_403_hint(exc) from exc
        if not isinstance(raw_board, list):
            raise UpstreamError(
                source="viaggiatreno",
                message=f"Unexpected non-list board response for station {station_id}.",
            )

        trains: list[dict[str, Any]] = []
        for item in raw_board[:capped_limit]:
            if not isinstance(item, dict):
                continue
            provvedimento = item.get("provvedimento")
            if kind == "departures":
                scheduled = _clean_str(item.get("compOrarioPartenza")) or _epoch_ms_to_hhmm(
                    item.get("orarioPartenza")
                )
                planned_plat = _clean_str(item.get("binarioProgrammatoPartenzaDescrizione")) or None
                actual_plat = _clean_str(item.get("binarioEffettivoPartenzaDescrizione")) or None
                peer_key, peer_val = "destination", _clean_str(item.get("destinazione"))
            else:
                scheduled = _clean_str(item.get("compOrarioArrivo")) or _epoch_ms_to_hhmm(
                    item.get("orarioArrivo")
                )
                planned_plat = _clean_str(item.get("binarioProgrammatoArrivoDescrizione")) or None
                actual_plat = _clean_str(item.get("binarioEffettivoArrivoDescrizione")) or None
                peer_key, peer_val = "origin", _clean_str(item.get("origine"))

            trains.append(
                {
                    "train_number": _clean_str(item.get("numeroTreno")),
                    "category": _extract_category(item),
                    peer_key: peer_val,
                    "origin_id": _clean_str(item.get("codOrigine")) or None,
                    "scheduled_time": scheduled,
                    "delay_minutes": item.get("ritardo"),
                    "planned_platform": planned_plat,
                    "actual_platform": actual_plat,
                    "running": bool(item.get("circolante", False)),
                    "at_station": bool(item.get("inStazione", False)),
                    "cancelled": provvedimento in (1, 3),
                    "status_note": _build_status_note(provvedimento, item.get("subTitle")),
                }
            )

        result: dict[str, Any] = {
            "source": "viaggiatreno",
            "station_id": station_id,
            "station_name": station_name,
            "board_type": kind,
            "queried_at": localized_dt.isoformat(timespec="seconds"),
            "count": len(trains),
            "total_available": len(raw_board),
            "trains": trains,
        }
        if candidate_stations:
            result["candidate_stations"] = candidate_stations
        return result

    async def get_train_status(
        self,
        train_number: str | int,
        *,
        origin_station_id: str | None = None,
    ) -> dict[str, Any]:
        """Track a live train by number using ViaggiaTreno autocomplete and andamentoTreno."""
        num = str(train_number).strip()
        if not num:
            raise ValueError("train_number must not be empty.")

        try:
            raw_autocomplete = await self._http.get_text(
                f"{VIAGGIATRENO_BASE}/cercaNumeroTrenoTrenoAutocomplete/{quote(num, safe='')}",
                source="viaggiatreno",
                cache_ttl=30.0,
            )
        except UpstreamError as exc:
            raise _with_viaggiatreno_403_hint(exc) from exc
        all_candidates = _parse_train_autocomplete(raw_autocomplete)
        candidates = [c for c in all_candidates if c["train_number"] == num]
        if not candidates:
            if all_candidates:
                close_matches: list[str] = []
                for c in all_candidates:
                    entry = f"{c['train_number']} ({c['label']})" if c.get("label") else c["train_number"]
                    if entry not in close_matches:
                        close_matches.append(entry)
                    if len(close_matches) >= 5:
                        break
                hint = (
                    "No exact match; close prefix matches on ViaggiaTreno: "
                    f"{', '.join(close_matches)}."
                )
            else:
                hint = "Check the train number; ViaggiaTreno tracks trains running today."
            raise UpstreamError(
                source="viaggiatreno",
                message=f"Train '{num}' not found on ViaggiaTreno.",
                hint=hint,
            )

        other_candidates: list[dict[str, str]] = []
        if origin_station_id is not None and origin_station_id.strip():
            target_orig = origin_station_id.strip().upper()
            matching = [c for c in candidates if c["origin_id"] == target_orig]
            if not matching:
                available = ", ".join(f"{c['origin_id']} ({c['label']})" for c in candidates)
                raise UpstreamError(
                    source="viaggiatreno",
                    message=(
                        f"Train '{num}' has no run originating from '{target_orig}'. "
                        f"Available origins: {available}."
                    ),
                )
            selected = matching[0]
        else:
            selected = candidates[0]
            if len(candidates) > 1:
                other_candidates = candidates[1:]

        try:
            data = await self._http.get_json(
                f"{VIAGGIATRENO_BASE}/andamentoTreno/"
                f"{selected['origin_id']}/{selected['train_number']}/{selected['midnight_ms']}",
                source="viaggiatreno",
                cache_ttl=20.0,
            )
        except UpstreamError as exc:
            raise _with_viaggiatreno_403_hint(exc) from exc
        if not isinstance(data, dict):
            raise UpstreamError(
                source="viaggiatreno",
                message=f"Unexpected non-object payload from andamentoTreno for train '{num}'.",
            )

        last_station = _clean_str(data.get("stazioneUltimoRilevamento"))
        if last_station in ("", "--"):
            last_station = ""

        stops: list[dict[str, Any]] = []
        for stop in data.get("fermate") or []:
            if not isinstance(stop, dict):
                continue
            planned_plat = (
                _clean_str(stop.get("binarioProgrammatoPartenzaDescrizione"))
                or _clean_str(stop.get("binarioProgrammatoArrivoDescrizione"))
                or None
            )
            actual_plat = (
                _clean_str(stop.get("binarioEffettivoPartenzaDescrizione"))
                or _clean_str(stop.get("binarioEffettivoArrivoDescrizione"))
                or None
            )
            stops.append(
                {
                    "station": _clean_str(stop.get("stazione")),
                    "station_id": _clean_str(stop.get("id")) or None,
                    "stop_type": _clean_str(stop.get("tipoFermata")) or None,
                    "scheduled_arrival": _epoch_ms_to_hhmm(stop.get("arrivo_teorico")),
                    "actual_arrival": _epoch_ms_to_hhmm(stop.get("arrivoReale")),
                    "arrival_delay": stop.get("ritardoArrivo"),
                    "scheduled_departure": _epoch_ms_to_hhmm(stop.get("partenza_teorica")),
                    "actual_departure": _epoch_ms_to_hhmm(stop.get("partenzaReale")),
                    "departure_delay": stop.get("ritardoPartenza"),
                    "planned_platform": planned_plat,
                    "actual_platform": actual_plat,
                }
            )

        provvedimento = data.get("provvedimento")
        result: dict[str, Any] = {
            "source": "viaggiatreno",
            "train_number": _clean_str(data.get("numeroTreno")) or selected["train_number"],
            "category": _extract_category(data),
            "origin": _clean_str(data.get("origine")),
            "origin_id": _clean_str(data.get("idOrigine")) or selected["origin_id"],
            "destination": _clean_str(data.get("destinazione")),
            "destination_id": _clean_str(data.get("idDestinazione")) or None,
            "midnight_ms": selected["midnight_ms"],
            "scheduled_departure": _clean_str(data.get("compOrarioPartenza"))
            or _epoch_ms_to_hhmm(data.get("orarioPartenza")),
            "scheduled_arrival": _clean_str(data.get("compOrarioArrivo"))
            or _epoch_ms_to_hhmm(data.get("orarioArrivo")),
            "delay_minutes": data.get("ritardo"),
            "running": bool(data.get("circolante", False)),
            "not_departed": bool(data.get("nonPartito", False)),
            "cancelled": provvedimento in (1, 3),
            "status_note": _build_status_note(provvedimento, data.get("subTitle")),
            "last_sighting_station": last_station or None,
            "last_sighting_time": _epoch_ms_to_hhmm(data.get("oraUltimoRilevamento")),
            "stops": stops,
        }
        if other_candidates:
            result["other_candidates"] = other_candidates
        return result

    async def _resolve_lefrecce_location(self, query: str) -> dict[str, Any]:
        cleaned = query.strip()
        if not cleaned:
            raise ValueError("Station query must not be empty.")
        if cleaned.isdigit():
            return {"id": int(cleaned), "name": cleaned}

        results = await self._http.get_json(
            f"{LEFRECCE_BASE}/locations/search",
            source="lefrecce",
            params={"name": cleaned, "limit": 10},
            cache_ttl=3600.0,
        )
        if not isinstance(results, list) or not results:
            raise UpstreamError(
                source="lefrecce",
                message=f"Station '{cleaned}' not found on LeFrecce.",
                hint="Try a full Italian station name (e.g. 'Milano Centrale', 'Milano Cadorna', 'Bergamo').",
            )

        q_fold = fold_text(cleaned)
        best = None
        for item in results:
            if not isinstance(item, dict) or item.get("id") is None:
                continue
            name = _clean_str(item.get("name") or item.get("displayName"))
            if fold_text(name) == q_fold:
                best = item
                break
        if best is None:
            best = next((item for item in results if isinstance(item, dict) and item.get("id") is not None), None)
        if best is None:
            raise UpstreamError(
                source="lefrecce",
                message=f"No valid location ID returned by LeFrecce for '{cleaned}'.",
            )

        return {
            "id": int(best["id"]),
            "name": _clean_str(best.get("name") or best.get("displayName") or cleaned),
        }

    async def plan_rail_trip(
        self,
        origin: str,
        destination: str,
        *,
        date: str | None = None,
        time: str | None = None,
        adults: int = 1,
        regional_only: bool = False,
        direct_only: bool = False,
        limit: int = 5,
    ) -> dict[str, Any]:
        """Plan rail itineraries & fares using LeFrecce BFF (covers Trenitalia + Trenord)."""
        if adults < 1:
            raise ValueError("adults must be >= 1.")
        capped_limit = max(1, min(limit, 20))
        departure_dt = _parse_date_time_rome(date, time)
        departure_iso = _format_lefrecce_iso(departure_dt)

        origin_loc, dest_loc = await asyncio.gather(
            self._resolve_lefrecce_location(origin),
            self._resolve_lefrecce_location(destination),
        )

        payload = {
            "departureLocationId": origin_loc["id"],
            "arrivalLocationId": dest_loc["id"],
            "departureTime": departure_iso,
            "adults": adults,
            "children": 0,
            "criteria": {
                "frecceOnly": False,
                "regionalOnly": regional_only,
                "noChanges": direct_only,
                "order": "DEPARTURE_DATE",
                "limit": capped_limit,
                "offset": 0,
            },
            "advancedSearchRequest": {"bestFare": False},
        }
        data = await self._http.post_json(
            f"{LEFRECCE_BASE}/ticket/solutions",
            source="lefrecce",
            json_body=payload,
        )
        if not isinstance(data, dict):
            raise UpstreamError(
                source="lefrecce",
                message="Unexpected non-object payload from LeFrecce /ticket/solutions.",
            )

        raw_solutions = data.get("solutions") if isinstance(data.get("solutions"), list) else []
        itineraries: list[dict[str, Any]] = []
        for entry in raw_solutions[:capped_limit]:
            if not isinstance(entry, dict):
                continue
            sol = entry.get("solution") if isinstance(entry.get("solution"), dict) else entry
            nodes = sol.get("nodes") if isinstance(sol.get("nodes"), list) else []
            legs: list[dict[str, Any]] = []
            for node in nodes:
                if not isinstance(node, dict):
                    continue
                train = node.get("train") if isinstance(node.get("train"), dict) else {}
                legs.append(
                    {
                        "origin": _clean_str(node.get("origin")),
                        "destination": _clean_str(node.get("destination")),
                        "departure_time": node.get("departureTime"),
                        "arrival_time": node.get("arrivalTime"),
                        "train_acronym": _clean_str(train.get("acronym")) or None,
                        "train_number": _clean_str(train.get("name")) or None,
                        "train_name": _clean_str(train.get("description")) or None,
                        "denomination": _clean_str(train.get("denomination")) or None,
                    }
                )

            price_obj = sol.get("price") if isinstance(sol.get("price"), dict) else None
            price: dict[str, Any] | None = None
            if price_obj and not price_obj.get("hideAmount") and price_obj.get("amount") is not None:
                price = {
                    "amount": price_obj.get("amount"),
                    "currency": price_obj.get("currency") or "EUR",
                }

            itineraries.append(
                {
                    "origin": _clean_str(sol.get("origin")) or origin_loc["name"],
                    "destination": _clean_str(sol.get("destination")) or dest_loc["name"],
                    "departure_time": sol.get("departureTime"),
                    "arrival_time": sol.get("arrivalTime"),
                    "duration": sol.get("duration"),
                    "changes": max(0, len(legs) - 1),
                    "status": sol.get("status"),
                    "price": price,
                    "legs": legs,
                }
            )

        return {
            "source": "lefrecce",
            "origin": origin_loc,
            "destination": dest_loc,
            "departure_time": departure_iso,
            "count": len(itineraries),
            "itineraries": itineraries,
        }

    async def get_trenord_direttrici(
        self,
        *,
        query: str | None = None,
        alerts_only: bool = False,
        news_limit: int = 3,
    ) -> dict[str, Any]:
        """Fetch live status, severity, and news across all Trenord direttrici (DC-R2 contract)."""
        raw = await self._http.get_json(
            TRENORD_DIRETTRICI_URL,
            source="trenord",
            headers=self._trenord_headers(),
            cache_ttl=120.0,
        )
        if not isinstance(raw, list):
            raise UpstreamError(
                source="trenord",
                message="Unexpected non-list payload from Trenord direttrici endpoint.",
            )

        q_fold = fold_text(query) if query and query.strip() else ""
        capped_news = max(0, news_limit)
        items: list[dict[str, Any]] = []

        for entry in raw:
            if not isinstance(entry, dict):
                continue
            code = _clean_str(entry.get("code") or entry.get("nome"))
            description = _clean_str(entry.get("descrizione") or entry.get("description"))
            name = _clean_str(entry.get("name") or description or code)
            alert_flag = bool(entry.get("alert", False))
            try:
                severity_code = int(entry.get("severity_code") or 0)
            except (TypeError, ValueError):
                severity_code = 0

            if alerts_only and not (alert_flag or severity_code > 0):
                continue
            if q_fold and (
                q_fold not in fold_text(code)
                and q_fold not in fold_text(name)
                and q_fold not in fold_text(description)
            ):
                continue

            raw_news = entry.get("news") if isinstance(entry.get("news"), list) else []
            news_items: list[dict[str, str]] = []
            for n in raw_news[:capped_news]:
                if not isinstance(n, dict):
                    continue
                title = _strip_html(_clean_str(n.get("title") or n.get("severity_description")))
                desc = _strip_html(_clean_str(n.get("description")))
                updated_at = _clean_str(n.get("updatedAt") or n.get("date"))
                news_items.append(
                    {
                        "title": title,
                        "description": desc,
                        "updated_at": updated_at,
                    }
                )

            items.append(
                {
                    "code": code,
                    "name": name,
                    "description": description,
                    "alert": alert_flag,
                    "severity_code": severity_code,
                    "news": news_items,
                }
            )

        return {
            "source": "trenord",
            "count": len(items),
            "total_direttrici": len(raw),
            "direttrici": items,
        }


__all__ = [
    "LEFRECCE_BASE",
    "RailClient",
    "TRENORD_DIRETTRICI_URL",
    "TRENORD_STATIONS_URL",
    "VIAGGIATRENO_BASE",
    "format_viaggiatreno_date",
]
