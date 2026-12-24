"""Rail clients for ViaggiaTreno (RFI/Trenord/FNM), Trenord public JSON, and LeFrecce BFF."""

from __future__ import annotations

import asyncio
import re
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from urllib.parse import quote

from ._utils import (
    clamp_int,
    clamp_limit,
    clean_str,
    gather_catching_exceptions,
    parse_rome_datetime,
    sanitize_coords,
    strip_html,
    to_bool,
    to_float,
    to_int,
)
from .config import ROME_TZ
from .http_client import HttpClient, UpstreamError, fold_text, rome_now

VIAGGIATRENO_BASE = "https://www.viaggiatreno.it/infomobilita/resteasy/viaggiatreno"
TRENORD_DIRETTRICI_URL = "https://www.trenord.it/mgmt/store-management-api/mia/direttrici/"
TRENORD_STATIONS_URL = "https://www.trenord.it/store-api/stations"
LEFRECCE_BASE = "https://www.lefrecce.it/Channels.Website.BFF.WEB/website"

_ENGLISH_WEEKDAYS = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")
_ENGLISH_MONTHS = ("", "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")

_STATION_CODE_RE = re.compile(r"^S\d{4,6}$", re.IGNORECASE | re.ASCII)
_MERGED_STATIONS_CACHE_KEY = "rail:lombardia_merged_stations"
_TRENORD_DIRETTRICI_CACHE_KEY = "rail:trenord_direttrici"
_MERGED_STATIONS_TTL = 21600.0  # 6 hours
_DEGRADED_STATIONS_TTL = 300.0  # 5 minutes if ViaggiaTreno or Trenord degraded
_VIAGGIATRENO_403_HINT = (
    "ViaggiaTreno temporarily blocked this request (HTTP 403 / Akamai rate-limiting or IP block). "
    "Try working alternatives: plan_rail_trip (LeFrecce live itineraries & fares), "
    "get_trenord_direttrici (Trenord line status & alerts), "
    "gtfs_stop_ephemeris(feed_id='trenord') (scheduled rail departures), "
    "or get_lombardia_stop_timetable (Muoversi in Lombardia)."
)


@dataclass(frozen=True, slots=True)
class _LombardiaRegistry:
    stations: list[dict[str, Any]]
    source: str
    warning: str | None


def _with_viaggiatreno_403_hint(exc: UpstreamError) -> UpstreamError:
    if exc.status_code == 403 and not exc.hint:
        return UpstreamError(
            source=exc.source,
            message=exc.message,
            status_code=exc.status_code,
            hint=_VIAGGIATRENO_403_HINT,
        )
    return exc


def _quote_path_segment(
    value: str,
    *,
    param_name: str,
    allow_dots: bool = False,
    upstream_source: str | None = None,
) -> str:
    """Percent-encode a URL path segment, rejecting '.'/'..' dot-segments and encoding '.' as '%2E'."""
    stripped = value.strip()
    if not stripped or (not allow_dots and stripped in (".", "..")):
        msg = f"Invalid {param_name} path segment: {value!r}."
        if upstream_source is not None:
            raise UpstreamError(source=upstream_source, message=msg)
        raise ValueError(msg)
    return quote(value, safe="").replace(".", "%2E")


def _localize_rome(dt: datetime) -> datetime:
    return dt.replace(tzinfo=ROME_TZ) if dt.tzinfo is None else dt.astimezone(ROME_TZ)


def _format_utc_offset(localized: datetime, *, colon: bool = False) -> str:
    offset = localized.utcoffset()
    total_minutes = int(offset.total_seconds() // 60) if offset is not None else 0
    sign = "+" if total_minutes >= 0 else "-"
    off_hours, off_mins = divmod(abs(total_minutes), 60)
    sep = ":" if colon else ""
    return f"{sign}{off_hours:02d}{sep}{off_mins:02d}"


def format_viaggiatreno_date(dt: datetime) -> str:
    """Format a datetime as a locale-independent URL-encoded ViaggiaTreno JS Date string.

    Uses hardcoded English weekday/month tuples and DST-aware Europe/Rome UTC offset
    (+0100 in CET, +0200 in CEST) so it never breaks under non-English OS locales.
    """
    localized = _localize_rome(dt)
    offset_str = _format_utc_offset(localized, colon=False)
    weekday = _ENGLISH_WEEKDAYS[localized.weekday()]
    month = _ENGLISH_MONTHS[localized.month]
    formatted = (
        f"{weekday} {month} {localized.day:02d} {localized.year:04d} "
        f"{localized.hour:02d}:{localized.minute:02d}:{localized.second:02d} GMT{offset_str}"
    )
    return quote(formatted, safe="")


def _epoch_ms_to_hhmm(ms: Any) -> str | None:
    parsed = to_float(ms)
    if parsed is None or parsed <= 0:
        return None
    ts = parsed / 1000.0
    try:
        return datetime.fromtimestamp(ts, tz=ROME_TZ).strftime("%H:%M")
    except (OverflowError, OSError, ValueError):
        return None


def _extract_category(item: dict[str, Any]) -> str:
    return clean_str(item.get("categoria")) or clean_str(item.get("categoriaDescrizione")) or ""


def _build_status_note(provvedimento: Any, subtitle: Any) -> str | None:
    notes: list[str] = []
    prov = to_int(provvedimento)
    if prov in (1, 3):
        notes.append("Cancelled")
    elif prov == 2:
        notes.append("Partially cancelled")
    sub = clean_str(subtitle)
    if sub:
        notes.append(sub)
    return " - ".join(notes) if notes else None


def _format_lefrecce_iso(dt: datetime) -> str:
    localized = _localize_rome(dt)
    offset_str = _format_utc_offset(localized, colon=True)
    return (
        f"{localized.year:04d}-{localized.month:02d}-{localized.day:02d}"
        f"T{localized.hour:02d}:{localized.minute:02d}:{localized.second:02d}.000"
        f"{offset_str}"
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


def _merge_lombardia_stations(
    vt_list: list[Any] | None,
    trenord_list: list[Any] | None,
) -> list[dict[str, Any]]:
    """Merge ViaggiaTreno Lombardia and Trenord station registries into a unified list."""
    merged_by_code: dict[str, dict[str, Any]] = {}
    extra_without_code: list[dict[str, Any]] = []

    for item in vt_list or []:
        if not isinstance(item, dict):
            continue
        raw_localita = item.get("localita")
        localita: dict[str, Any] = raw_localita if isinstance(raw_localita, dict) else {}
        code = (clean_str(item.get("codiceStazione")) or clean_str(localita.get("id")) or "").upper()
        if not code:
            continue
        name = (
            clean_str(localita.get("nomeLungo"))
            or clean_str(localita.get("nomeBreve"))
            or clean_str(localita.get("label"))
            or code
        )
        short_name = clean_str(localita.get("nomeBreve"))
        vt_lat, vt_lon = sanitize_coords(item.get("lat"), item.get("lon"))
        merged_by_code[code] = {
            "station_id": code,
            "name": name,
            "short_name": short_name,
            "lat": vt_lat,
            "lon": vt_lon,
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
        code = (clean_str(item.get("CodiceMIR")) or "").upper()
        name = clean_str(item.get("NomeGeoStazioni")) or clean_str(item.get("Comune")) or ""
        if not name and not code:
            continue

        tn_lat: float | None = None
        tn_lon: float | None = None
        loc = item.get("Location")
        if isinstance(loc, dict) and isinstance(loc.get("coordinates"), list) and len(loc["coordinates"]) >= 2:
            tn_lat, tn_lon = sanitize_coords(loc["coordinates"][1], loc["coordinates"][0])

        direttrici_raw = item.get("Direttrici")
        direttrici = (
            [d_clean for d in direttrici_raw if (d_clean := clean_str(d))] if isinstance(direttrici_raw, list) else []
        )
        tariff_zone = clean_str(item.get("tariff_zone"))
        municipality = clean_str(item.get("Comune"))
        province = clean_str(item.get("Prov"))
        region = clean_str(item.get("Regione"))

        if code and code in merged_by_code:
            entry = merged_by_code[code]
            if tn_lat is not None and tn_lon is not None:
                entry["lat"] = tn_lat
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

    return list(merged_by_code.values()) + extra_without_code


def _select_train_candidate(
    num: str,
    all_candidates: list[dict[str, str]],
    origin_station_id: str | None,
) -> tuple[dict[str, str], list[dict[str, str]]]:
    """Select the exact matching train run and any remaining disambiguation candidates."""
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
            hint = f"No exact match; close prefix matches on ViaggiaTreno: {', '.join(close_matches)}."
        else:
            hint = "Check the train number; ViaggiaTreno tracks trains running today."
        raise UpstreamError(
            source="viaggiatreno",
            message=f"Train '{num}' not found on ViaggiaTreno.",
            hint=hint,
        )

    if origin_station_id is not None and origin_station_id.strip():
        target_orig = origin_station_id.strip().upper()
        matching = [c for c in candidates if c["origin_id"] == target_orig]
        if not matching:
            available = ", ".join(f"{c['origin_id']} ({c['label']})" for c in candidates)
            raise UpstreamError(
                source="viaggiatreno",
                message=f"Train '{num}' has no run originating from '{target_orig}'. Available origins: {available}.",
            )
        return matching[0], matching[1:]

    return candidates[0], candidates[1:]


def _parse_train_stops(fermate_raw: Any) -> list[dict[str, Any]]:
    """Parse ViaggiaTreno ``fermate`` stop entries into normalized stop dictionaries."""
    if not isinstance(fermate_raw, list):
        return []
    stops: list[dict[str, Any]] = []
    for stop in fermate_raw:
        if not isinstance(stop, dict):
            continue
        planned_plat = clean_str(stop.get("binarioProgrammatoPartenzaDescrizione")) or clean_str(
            stop.get("binarioProgrammatoArrivoDescrizione")
        )
        actual_plat = clean_str(stop.get("binarioEffettivoPartenzaDescrizione")) or clean_str(
            stop.get("binarioEffettivoArrivoDescrizione")
        )
        stops.append(
            {
                "station": clean_str(stop.get("stazione")) or "",
                "station_id": clean_str(stop.get("id")),
                "stop_type": clean_str(stop.get("tipoFermata")),
                "scheduled_arrival": _epoch_ms_to_hhmm(stop.get("arrivo_teorico")),
                "actual_arrival": _epoch_ms_to_hhmm(stop.get("arrivoReale")),
                "arrival_delay": to_int(stop.get("ritardoArrivo")),
                "scheduled_departure": _epoch_ms_to_hhmm(stop.get("partenza_teorica")),
                "actual_departure": _epoch_ms_to_hhmm(stop.get("partenzaReale")),
                "departure_delay": to_int(stop.get("ritardoPartenza")),
                "planned_platform": planned_plat,
                "actual_platform": actual_plat,
            }
        )
    return stops


def _validate_lefrecce_endpoint(value: str | int, *, param_name: str) -> str | int:
    """Validate a LeFrecce origin/destination argument (non-empty string or positive integer ID)."""
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise ValueError(f"{param_name} must be a non-empty string or positive integer, got {value!r}.")
    if isinstance(value, int):
        if value <= 0:
            raise ValueError(f"{param_name} integer ID must be positive, got {value!r}.")
        return value
    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"{param_name} must not be empty.")
    if cleaned.isascii() and cleaned.isdigit() and int(cleaned) <= 0:
        raise ValueError(f"{param_name} numeric ID must be positive, got {value!r}.")
    return cleaned


class RailClient:
    """Async client for Italian & Lombardia rail APIs (ViaggiaTreno, Trenord, LeFrecce)."""

    VIAGGIATRENO_BASE = VIAGGIATRENO_BASE
    TRENORD_DIRETTRICI_URL = TRENORD_DIRETTRICI_URL
    TRENORD_STATIONS_URL = TRENORD_STATIONS_URL
    LEFRECCE_BASE = LEFRECCE_BASE

    def __init__(self, http: HttpClient) -> None:
        self._http = http

    def _trenord_headers(self) -> dict[str, str]:
        return {"Accept": "application/json,*/*"}

    async def _get_lombardia_registry(self) -> tuple[list[dict[str, Any]], str, str | None]:
        cached = self._http.cache.get(_MERGED_STATIONS_CACHE_KEY)
        if isinstance(cached, _LombardiaRegistry):
            return (cached.stations, cached.source, cached.warning)

        vt_task = self._http.get_json(
            f"{VIAGGIATRENO_BASE}/elencoStazioni/1",
            source="viaggiatreno",
            cache_ttl=None,
        )
        tn_task = self._http.get_json(
            TRENORD_STATIONS_URL,
            source="trenord",
            headers=self._trenord_headers(),
            cache_ttl=None,
        )
        vt_res, tn_res = await gather_catching_exceptions(vt_task, tn_task)

        vt_list: list[Any] | None = None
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

        trenord_list: list[Any] | None = None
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
                warning = "ViaggiaTreno stations endpoint unavailable; showing Trenord stations registry only."
            else:
                warning = (
                    "ViaggiaTreno stations endpoint returned an unexpected format; "
                    "showing Trenord stations registry only."
                )

        stations = _merge_lombardia_stations(vt_list, trenord_list)
        entry = _LombardiaRegistry(stations=stations, source=registry_source, warning=warning)
        ttl = _DEGRADED_STATIONS_TTL if warning else _MERGED_STATIONS_TTL
        self._http.cache.set(_MERGED_STATIONS_CACHE_KEY, entry, ttl)
        return (entry.stations, entry.source, entry.warning)

    async def _search_national_fallback(
        self,
        cleaned: str,
        *,
        limit: int,
        registry_source: str,
    ) -> list[dict[str, Any]]:
        """Query ViaggiaTreno national ``cercaStazione`` fallback and project matches."""
        normalized_key = " ".join(cleaned.casefold().split())
        fallback_cache_key = f"rail:cerca_stazione:{normalized_key}"
        fallback_data = self._http.cache.get(fallback_cache_key)
        from_cache = fallback_data is not None
        if not from_cache:
            encoded_query = _quote_path_segment(cleaned, param_name="query")
            fallback_url = f"{VIAGGIATRENO_BASE}/cercaStazione/{encoded_query}"
            try:
                fallback_data = await self._http.get_json(
                    fallback_url,
                    source="viaggiatreno",
                    cache_ttl=None,
                )
            except UpstreamError as exc:
                if registry_source == "trenord":
                    return []
                raise _with_viaggiatreno_403_hint(exc) from exc

        if not isinstance(fallback_data, list):
            return []

        parsed_fallback: list[dict[str, Any]] = []
        for raw in fallback_data:
            if not isinstance(raw, dict):
                continue
            sid = (clean_str(raw.get("id")) or "").upper() or None
            sname = clean_str(raw.get("nomeLungo")) or clean_str(raw.get("label")) or clean_str(raw.get("nomeBreve"))
            if not sname and not sid:
                continue
            parsed_fallback.append(
                self._project_station(
                    {
                        "station_id": sid,
                        "name": sname or sid,
                        "short_name": clean_str(raw.get("nomeBreve")),
                        "sources": ["viaggiatreno"],
                    }
                )
            )
        if parsed_fallback and not from_cache:
            self._http.cache.set(fallback_cache_key, fallback_data, 3600.0)
        return parsed_fallback[:limit]

    async def search_stations(self, query: str, *, limit: int = 15) -> dict[str, Any]:
        """Search Lombardia (and fallback national) rail stations with accent-folded matching."""
        if not isinstance(query, str):
            raise ValueError(f"query must be a string, got {query!r}.")
        cleaned = query.strip()
        capped_limit = clamp_limit(limit, default=15, max_limit=100)
        if not cleaned:
            return {
                "query": cleaned,
                "source": "viaggiatreno+trenord",
                "count": 0,
                "stations": [],
            }

        q_fold = fold_text(cleaned)
        if not q_fold:
            return {
                "query": cleaned,
                "source": "viaggiatreno+trenord",
                "count": 0,
                "stations": [],
            }

        stations, registry_source, warning = await self._get_lombardia_registry()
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
            fallback_matches = await self._search_national_fallback(
                cleaned,
                limit=capped_limit,
                registry_source=registry_source,
            )
            if fallback_matches:
                matches = fallback_matches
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
        if not isinstance(board_type, str):
            raise ValueError(f"board_type must be a string, got {board_type!r}.")
        kind = board_type.strip().lower()
        if kind not in ("departures", "arrivals"):
            raise ValueError(f"Invalid board_type {board_type!r}; expected 'departures' or 'arrivals'.")

        if not isinstance(station, str):
            raise ValueError(f"station must be a string, got {station!r}.")
        cleaned_station = station.strip()
        if not cleaned_station:
            raise ValueError("station must not be empty.")

        if dt is not None and not isinstance(dt, datetime):
            raise ValueError(f"dt must be a datetime or None, got {dt!r}.")

        capped_limit = clamp_limit(limit, default=20, max_limit=100)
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
                fold_text(str(c.get("name") or "")).startswith(top_fold) for c in coded_candidates[1:]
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

        encoded_station_id = _quote_path_segment(station_id, param_name="station_id", upstream_source="viaggiatreno")
        effective_dt = dt if dt is not None else rome_now().replace(second=0, microsecond=0)
        localized_dt = _localize_rome(effective_dt)
        encoded_dt = format_viaggiatreno_date(localized_dt)
        endpoint = "partenze" if kind == "departures" else "arrivi"

        try:
            raw_board = await self._http.get_json(
                f"{VIAGGIATRENO_BASE}/{endpoint}/{encoded_station_id}/{encoded_dt}",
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
        for item in raw_board:
            if len(trains) >= capped_limit:
                break
            if not isinstance(item, dict):
                continue
            provvedimento = to_int(item.get("provvedimento"))
            if kind == "departures":
                scheduled = clean_str(item.get("compOrarioPartenza")) or _epoch_ms_to_hhmm(item.get("orarioPartenza"))
                planned_plat = clean_str(item.get("binarioProgrammatoPartenzaDescrizione"))
                actual_plat = clean_str(item.get("binarioEffettivoPartenzaDescrizione"))
                peer_key, peer_val = "destination", clean_str(item.get("destinazione")) or ""
            else:
                scheduled = clean_str(item.get("compOrarioArrivo")) or _epoch_ms_to_hhmm(item.get("orarioArrivo"))
                planned_plat = clean_str(item.get("binarioProgrammatoArrivoDescrizione"))
                actual_plat = clean_str(item.get("binarioEffettivoArrivoDescrizione"))
                peer_key, peer_val = "origin", clean_str(item.get("origine")) or ""

            trains.append(
                {
                    "train_number": clean_str(item.get("numeroTreno")) or "",
                    "category": _extract_category(item),
                    peer_key: peer_val,
                    "origin_id": clean_str(item.get("codOrigine")),
                    "scheduled_time": scheduled,
                    "delay_minutes": to_int(item.get("ritardo")),
                    "planned_platform": planned_plat,
                    "actual_platform": actual_plat,
                    "running": to_bool(item.get("circolante"), default=False),
                    "at_station": to_bool(item.get("inStazione"), default=False),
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
        if isinstance(train_number, bool) or not isinstance(train_number, (str, int)):
            raise ValueError(f"train_number must be a non-empty string or positive integer, got {train_number!r}.")
        if isinstance(train_number, int):
            if train_number <= 0:
                raise ValueError(f"train_number must be positive, got {train_number!r}.")
            num = str(train_number)
        else:
            num = train_number.strip()
        if not num:
            raise ValueError("train_number must not be empty.")

        if origin_station_id is not None and not isinstance(origin_station_id, str):
            raise ValueError(f"origin_station_id must be a string or None, got {origin_station_id!r}.")

        encoded_num = _quote_path_segment(num, param_name="train_number")
        try:
            raw_autocomplete = await self._http.get_text(
                f"{VIAGGIATRENO_BASE}/cercaNumeroTrenoTrenoAutocomplete/{encoded_num}",
                source="viaggiatreno",
                cache_ttl=30.0,
            )
        except UpstreamError as exc:
            raise _with_viaggiatreno_403_hint(exc) from exc

        all_candidates = _parse_train_autocomplete(raw_autocomplete)
        selected, other_candidates = _select_train_candidate(num, all_candidates, origin_station_id)

        midnight_ms = selected["midnight_ms"]
        if not midnight_ms or not (midnight_ms.isascii() and midnight_ms.isdigit()):
            raise UpstreamError(
                source="viaggiatreno",
                message=(
                    f"Invalid midnight timestamp {midnight_ms!r} returned by ViaggiaTreno autocomplete "
                    f"for train '{num}'."
                ),
            )

        encoded_origin = _quote_path_segment(
            selected["origin_id"],
            param_name="origin_id",
            upstream_source="viaggiatreno",
        )
        encoded_train = _quote_path_segment(
            selected["train_number"],
            param_name="train_number",
            upstream_source="viaggiatreno",
        )
        encoded_midnight = _quote_path_segment(
            midnight_ms,
            param_name="midnight_ms",
            upstream_source="viaggiatreno",
        )

        try:
            data = await self._http.get_json(
                f"{VIAGGIATRENO_BASE}/andamentoTreno/{encoded_origin}/{encoded_train}/{encoded_midnight}",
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

        last_station = clean_str(data.get("stazioneUltimoRilevamento"))
        if last_station == "--":
            last_station = None

        stops = _parse_train_stops(data.get("fermate"))
        provvedimento = to_int(data.get("provvedimento"))
        result: dict[str, Any] = {
            "source": "viaggiatreno",
            "train_number": clean_str(data.get("numeroTreno")) or selected["train_number"],
            "category": _extract_category(data),
            "origin": clean_str(data.get("origine")) or "",
            "origin_id": clean_str(data.get("idOrigine")) or selected["origin_id"],
            "destination": clean_str(data.get("destinazione")) or "",
            "destination_id": clean_str(data.get("idDestinazione")),
            "midnight_ms": midnight_ms,
            "scheduled_departure": clean_str(data.get("compOrarioPartenza"))
            or _epoch_ms_to_hhmm(data.get("orarioPartenza")),
            "scheduled_arrival": clean_str(data.get("compOrarioArrivo")) or _epoch_ms_to_hhmm(data.get("orarioArrivo")),
            "delay_minutes": to_int(data.get("ritardo")),
            "running": to_bool(data.get("circolante"), default=False),
            "not_departed": to_bool(data.get("nonPartito"), default=False),
            "cancelled": provvedimento in (1, 3),
            "status_note": _build_status_note(provvedimento, data.get("subTitle")),
            "last_sighting_station": last_station,
            "last_sighting_time": _epoch_ms_to_hhmm(data.get("oraUltimoRilevamento")),
            "stops": stops,
        }
        if other_candidates:
            result["other_candidates"] = other_candidates
        return result

    async def _resolve_lefrecce_location(self, query: str | int) -> dict[str, Any]:
        validated = _validate_lefrecce_endpoint(query, param_name="query")
        if isinstance(validated, int):
            return {"id": validated, "name": str(validated)}
        if validated.isascii() and validated.isdigit():
            return {"id": int(validated), "name": validated}

        normalized_key = " ".join(validated.casefold().split())
        cache_key = f"rail:lefrecce_loc:{normalized_key}"
        results = self._http.cache.get(cache_key)
        from_cache = results is not None
        if not from_cache:
            results = await self._http.get_json(
                f"{LEFRECCE_BASE}/locations/search",
                source="lefrecce",
                params={"name": validated, "limit": 10},
                cache_ttl=None,
            )
        if not isinstance(results, list) or not results:
            raise UpstreamError(
                source="lefrecce",
                message=f"Station '{validated}' not found on LeFrecce.",
                hint="Try a full Italian station name (e.g. 'Milano Centrale', 'Milano Cadorna', 'Bergamo').",
            )

        q_fold = fold_text(validated)
        best: dict[str, Any] | None = None
        best_id: int | None = None
        for item in results:
            if not isinstance(item, dict):
                continue
            item_id = to_int(item.get("id"))
            if item_id is None:
                continue
            name = clean_str(item.get("name")) or clean_str(item.get("displayName")) or ""
            if fold_text(name) == q_fold:
                best = item
                best_id = item_id
                break
        if best is None:
            for item in results:
                if not isinstance(item, dict):
                    continue
                item_id = to_int(item.get("id"))
                if item_id is not None:
                    best = item
                    best_id = item_id
                    break
        if best is None or best_id is None:
            raise UpstreamError(
                source="lefrecce",
                message=f"No valid location ID returned by LeFrecce for '{validated}'.",
            )

        if not from_cache:
            self._http.cache.set(cache_key, results, 3600.0)

        return {
            "id": best_id,
            "name": clean_str(best.get("name")) or clean_str(best.get("displayName")) or validated,
        }

    async def plan_rail_trip(
        self,
        origin: str | int,
        destination: str | int,
        *,
        date: str | None = None,
        time: str | None = None,
        adults: int = 1,
        regional_only: bool = False,
        direct_only: bool = False,
        limit: int = 5,
    ) -> dict[str, Any]:
        """Plan rail itineraries & fares using LeFrecce BFF (covers Trenitalia + Trenord)."""
        if isinstance(adults, bool) or not isinstance(adults, int) or adults < 1:
            raise ValueError("adults must be an integer >= 1.")
        capped_limit = clamp_limit(limit, default=5, max_limit=20)
        departure_dt = parse_rome_datetime(date, time, now=rome_now().replace(second=0, microsecond=0))
        departure_iso = _format_lefrecce_iso(departure_dt)
        validated_origin = _validate_lefrecce_endpoint(origin, param_name="origin")
        validated_dest = _validate_lefrecce_endpoint(destination, param_name="destination")

        origin_loc, dest_loc = await asyncio.gather(
            self._resolve_lefrecce_location(validated_origin),
            self._resolve_lefrecce_location(validated_dest),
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

        solutions_val = data.get("solutions")
        raw_solutions: list[Any] = solutions_val if isinstance(solutions_val, list) else []
        itineraries: list[dict[str, Any]] = []
        for entry in raw_solutions:
            if len(itineraries) >= capped_limit:
                break
            if not isinstance(entry, dict):
                continue
            sol_val = entry.get("solution")
            sol: dict[str, Any] = sol_val if isinstance(sol_val, dict) else entry
            nodes_val = sol.get("nodes")
            nodes: list[Any] = nodes_val if isinstance(nodes_val, list) else []
            legs: list[dict[str, Any]] = []
            for node in nodes:
                if not isinstance(node, dict):
                    continue
                train_val = node.get("train")
                train: dict[str, Any] = train_val if isinstance(train_val, dict) else {}
                legs.append(
                    {
                        "origin": clean_str(node.get("origin")) or "",
                        "destination": clean_str(node.get("destination")) or "",
                        "departure_time": node.get("departureTime"),
                        "arrival_time": node.get("arrivalTime"),
                        "train_acronym": clean_str(train.get("acronym")),
                        "train_number": clean_str(train.get("name")),
                        "train_name": clean_str(train.get("description")),
                        "denomination": clean_str(train.get("denomination")),
                    }
                )

            price_val = sol.get("price")
            price_obj: dict[str, Any] | None = price_val if isinstance(price_val, dict) else None
            price: dict[str, Any] | None = None
            if (
                price_obj
                and not to_bool(price_obj.get("hideAmount"), default=False)
                and price_obj.get("amount") is not None
            ):
                price = {
                    "amount": price_obj.get("amount"),
                    "currency": price_obj.get("currency") or "EUR",
                }

            itineraries.append(
                {
                    "origin": clean_str(sol.get("origin")) or origin_loc["name"],
                    "destination": clean_str(sol.get("destination")) or dest_loc["name"],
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
        """Fetch live status, severity, and news across all Trenord direttrici."""
        if query is not None and not isinstance(query, str):
            raise ValueError(f"query must be a string or None, got {query!r}.")
        if news_limit is None:
            raise ValueError("news_limit must be an integer, got None.")
        capped_news = clamp_int(news_limit, default=3, min_value=0, max_value=20, param_name="news_limit")

        raw = self._http.cache.get(_TRENORD_DIRETTRICI_CACHE_KEY)
        from_cache = raw is not None
        if not from_cache:
            raw = await self._http.get_json(
                TRENORD_DIRETTRICI_URL,
                source="trenord",
                headers=self._trenord_headers(),
                cache_ttl=None,
            )
        if not isinstance(raw, list):
            raise UpstreamError(
                source="trenord",
                message="Unexpected non-list payload from Trenord direttrici endpoint.",
            )
        if not from_cache:
            self._http.cache.set(_TRENORD_DIRETTRICI_CACHE_KEY, raw, 120.0)

        cleaned_query = query.strip() if query else ""
        q_fold = fold_text(cleaned_query) if cleaned_query else ""
        if cleaned_query and not q_fold:
            return {
                "source": "trenord",
                "count": 0,
                "total_direttrici": len(raw),
                "direttrici": [],
            }

        items: list[dict[str, Any]] = []

        for entry in raw:
            if not isinstance(entry, dict):
                continue
            code = clean_str(entry.get("code")) or clean_str(entry.get("nome")) or ""
            description = clean_str(entry.get("descrizione")) or clean_str(entry.get("description")) or ""
            name = clean_str(entry.get("name")) or description or code
            alert_flag = to_bool(entry.get("alert"), default=False)
            severity_code = to_int(entry.get("severity_code")) or 0

            if alerts_only and not (alert_flag or severity_code > 0):
                continue
            if q_fold and (
                q_fold not in fold_text(code) and q_fold not in fold_text(name) and q_fold not in fold_text(description)
            ):
                continue

            news_val = entry.get("news")
            raw_news: list[Any] = news_val if isinstance(news_val, list) else []
            news_items: list[dict[str, str]] = []
            for n in raw_news:
                if len(news_items) >= capped_news:
                    break
                if not isinstance(n, dict):
                    continue
                title = strip_html(clean_str(n.get("title")) or clean_str(n.get("severity_description")))
                desc = strip_html(clean_str(n.get("description")))
                updated_at = clean_str(n.get("updatedAt")) or clean_str(n.get("date")) or ""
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
    "TRENORD_DIRETTRICI_URL",
    "TRENORD_STATIONS_URL",
    "VIAGGIATRENO_BASE",
    "RailClient",
    "format_viaggiatreno_date",
]
