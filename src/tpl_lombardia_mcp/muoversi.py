"""Client for Regione Lombardia Muoversi in Lombardia official /planner/api."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from typing import Any

from ._utils import (
    clamp_int,
    clamp_limit,
    clean_str,
    parse_rome_datetime,
    sanitize_coords,
    to_float,
    to_int,
    validate_coords,
)
from .http_client import HttpClient, UpstreamError, fold_text

BASE_URL = "https://www.muoversi.regione.lombardia.it/planner/api"

TRANSPORT_MODES: dict[str, str] = {
    "train": "1",
    "metro": "2",
    "bus": "3",
    "tram": "4",
    "ferry": "5",
    "cableway": "6",
}

_MODE_ALIASES: dict[str, str] = {
    **TRANSPORT_MODES,
    "subway": "2",
    "ship": "5",
}

TRANSPORT_CODE_TO_NAME: dict[str, str] = {
    "1": "train",
    "2": "metro",
    "3": "bus",
    "4": "tram",
    "5": "ferry",
    "6": "cableway",
}

DEFAULT_MODE_CODES: tuple[str, ...] = ("1", "2", "3", "4", "5", "6")
_VALID_SEARCH_KINDS = frozenset({"stops", "lines", "localities", "nearby"})
_TEXT_SEARCH_ENDPOINTS: dict[str, str] = {
    "stops": "stopsArea",
    "lines": "lines",
    "localities": "localities",
}
_INFO_CACHE_KEY = "muoversi:info"
_MAX_DISTANCE_M = 50_000


def normalize_modes(modes: Sequence[str | int] | None) -> list[str]:
    """Normalize friendly mode names or numeric codes ('1'..'6' / 1..6) to Muoversi mode codes."""
    if modes is None:
        return list(DEFAULT_MODE_CODES)
    if isinstance(modes, (str, bytes)) or not isinstance(modes, Sequence):
        raise ValueError("modes must be a sequence of mode names/codes, not a bare string or bytes.")
    if not modes:
        return list(DEFAULT_MODE_CODES)

    normalized: list[str] = []
    seen: set[str] = set()
    for raw in modes:
        if isinstance(raw, bool) or not isinstance(raw, (str, int)):
            raise ValueError(f"Invalid transport mode {raw!r}. Expected mode name string or integer code 1..6.")
        token = str(raw).strip().lower()
        if not token:
            continue
        if token in TRANSPORT_CODE_TO_NAME:
            code = token
        elif token in _MODE_ALIASES:
            code = _MODE_ALIASES[token]
        else:
            valid = ", ".join(sorted(TRANSPORT_MODES))
            raise ValueError(f"Unknown transport mode {raw!r}. Expected one of: {valid}, or codes '1'..'6'.")
        if code not in seen:
            seen.add(code)
            normalized.append(code)

    return normalized or list(DEFAULT_MODE_CODES)


def _format_muoversi_date_time(date_str: str | None, time_str: str | None) -> tuple[str, str]:
    dt = parse_rome_datetime(date_str, time_str)
    return dt.strftime("%d/%m/%Y"), dt.strftime("%H:%M")


def _clamp_max_distance_m(max_distance_m: int, *, default: int = 500) -> int:
    if max_distance_m is None:
        raise ValueError("max_distance_m must be an integer, got None.")
    return clamp_int(
        max_distance_m,
        default=default,
        min_value=1,
        max_value=_MAX_DISTANCE_M,
        param_name="max_distance_m",
    )


def _extract_valid_xy(item: dict[str, Any]) -> tuple[str, str] | None:
    """Validate candidate Muoversi x (lon) and y (lat), rejecting non-finite, out-of-bounds, and (0, 0)."""
    lat, lon = sanitize_coords(item.get("y"), item.get("x"))
    if lat is None or lon is None:
        return None
    x_str = clean_str(item.get("x")) or str(lon)
    y_str = clean_str(item.get("y")) or str(lat)
    return x_str, y_str


def _normalize_leg_mode(tcode: str, tdesc: str) -> str:
    mapped = TRANSPORT_CODE_TO_NAME.get(tcode)
    if mapped is not None:
        return mapped
    if not tdesc:
        return "walk"
    folded = fold_text(tdesc)
    if "piedi" in folded or folded in ("walk", "walking", "foot", "on foot"):
        return "walk"
    return tdesc.lower()


class MuoversiClient:
    """Async client for Muoversi in Lombardia official intermodal planner & timetables API."""

    BASE_URL = BASE_URL

    def __init__(self, http: HttpClient) -> None:
        self._http = http

    async def _post_text_search(self, endpoint: str, text: str, max_result: int = 5) -> list[dict[str, Any]]:
        data = await self._http.post_json(
            f"{BASE_URL}/{endpoint}",
            source="muoversi",
            json_body={"text": text, "maxResult": max_result},
        )
        if not isinstance(data, list):
            raise UpstreamError(
                source="muoversi",
                message=f"Unexpected non-list payload from Muoversi /{endpoint}.",
            )
        return [item for item in data if isinstance(item, dict)]

    @staticmethod
    def _pick_best_stop_with_coords(
        query: str,
        candidates: list[dict[str, Any]],
    ) -> dict[str, str] | None:
        q_fold = fold_text(query)
        with_coords: list[tuple[dict[str, Any], str, str]] = []
        for cand in candidates:
            xy = _extract_valid_xy(cand)
            if xy is not None:
                with_coords.append((cand, xy[0], xy[1]))
        if not with_coords:
            return None

        best_entry: tuple[dict[str, Any], str, str] | None = None
        for entry in with_coords:
            cand = entry[0]
            name = clean_str(cand.get("stopArea")) or clean_str(cand.get("name")) or ""
            if fold_text(name) == q_fold:
                best_entry = entry
                break
        if best_entry is None:
            best_entry = with_coords[0]

        best_cand, x_str, y_str = best_entry
        return {
            "name": clean_str(best_cand.get("stopArea")) or clean_str(best_cand.get("name")) or query,
            "x": x_str,
            "y": y_str,
        }

    async def _resolve_location(
        self,
        query: str,
        lat: float | None,
        lon: float | None,
        *,
        fallback_localities: bool = True,
    ) -> dict[str, str]:
        if not isinstance(query, str):
            raise ValueError(f"Location query must be a string, got {query!r}.")
        coords = validate_coords(lat, lon, required=False)
        cleaned = query.strip()
        if coords is not None:
            lat_f, lon_f = coords
            return {"name": cleaned or "Coordinate", "x": str(lon_f), "y": str(lat_f)}
        if not cleaned:
            raise ValueError("Location query must not be empty.")

        stop_candidates = await self._post_text_search("stopsArea", cleaned, max_result=5)
        picked = self._pick_best_stop_with_coords(cleaned, stop_candidates)
        if picked is not None:
            return picked

        if fallback_localities:
            localities = await self._post_text_search("localities", cleaned, max_result=5)
            tried_folded: set[str] = {fold_text(cleaned)}
            for loc in localities:
                loc_name = clean_str(loc.get("locality")) or clean_str(loc.get("name"))
                xy = _extract_valid_xy(loc)
                if xy is not None:
                    return {"name": loc_name or cleaned, "x": xy[0], "y": xy[1]}
                if loc_name:
                    loc_fold = fold_text(loc_name)
                    if loc_fold and loc_fold not in tried_folded:
                        tried_folded.add(loc_fold)
                        retry_candidates = await self._post_text_search("stopsArea", loc_name, max_result=5)
                        picked = self._pick_best_stop_with_coords(loc_name, retry_candidates)
                        if picked is not None:
                            return picked

        raise UpstreamError(
            source="muoversi",
            message=f"Could not resolve coordinates for '{cleaned}'.",
            hint="Use search_lombardia_stops or supply explicit lat/lon coordinates.",
        )

    async def _search_nearby(
        self,
        *,
        query: str | None,
        lat: float | None,
        lon: float | None,
        max_distance_m: int,
        modes: Sequence[str | int] | None,
        limit: int,
    ) -> dict[str, Any]:
        lat_f, lon_f = validate_coords(lat, lon, required=True)
        clamped_distance_m = _clamp_max_distance_m(max_distance_m, default=500)
        normalized_modes = normalize_modes(modes)
        date_str, time_str = _format_muoversi_date_time(None, None)
        payload = {
            "stop": clean_str(query) or "Coordinate",
            "x": str(lon_f),
            "y": str(lat_f),
            "rifDate": "0",
            "fromDate": date_str,
            "when": time_str,
            "options": normalized_modes,
            "maxDistance": str(clamped_distance_m),
        }
        data = await self._http.post_json(
            f"{BASE_URL}/searchNearby",
            source="muoversi",
            json_body=payload,
        )
        if not isinstance(data, dict) or not isinstance(data.get("stops"), list):
            raise UpstreamError(
                source="muoversi",
                message="Unexpected payload format from Muoversi /searchNearby; expected object with 'stops' list.",
            )

        results: list[dict[str, Any]] = []
        for item in data["stops"]:
            if len(results) >= limit:
                break
            if not isinstance(item, dict):
                continue
            tcode = clean_str(item.get("transportClass")) or ""
            raw_lines = item.get("line")
            lines = (
                [line_str for entry in raw_lines if (line_str := clean_str(entry))]
                if isinstance(raw_lines, list)
                else []
            )
            results.append(
                {
                    "id": clean_str(item.get("id")),
                    "name": clean_str(item.get("name")) or "",
                    "lines": lines,
                    "transport": TRANSPORT_CODE_TO_NAME.get(tcode, tcode or None),
                    "transport_code": tcode or None,
                    "lat": to_float(item.get("y")),
                    "lon": to_float(item.get("x")),
                }
            )
        return {
            "source": "muoversi",
            "kind": "nearby",
            "lat": lat_f,
            "lon": lon_f,
            "max_distance_m": clamped_distance_m,
            "count": len(results),
            "results": results,
        }

    async def search(
        self,
        *,
        query: str | None = None,
        kind: str = "stops",
        lat: float | None = None,
        lon: float | None = None,
        max_distance_m: int = 500,
        modes: Sequence[str | int] | None = None,
        limit: int = 15,
    ) -> dict[str, Any]:
        """Search Lombardia stops, lines, localities, or stops nearby coordinates."""
        if not isinstance(kind, str):
            raise ValueError(f"kind must be a string, got {kind!r}.")
        normalized_kind = kind.strip().lower()
        if normalized_kind not in _VALID_SEARCH_KINDS:
            valid = ", ".join(sorted(_VALID_SEARCH_KINDS))
            raise ValueError(f"Invalid kind {kind!r}; expected one of: {valid}.")

        if query is not None and not isinstance(query, str):
            raise ValueError(f"query must be a string or None, got {query!r}.")

        capped_limit = clamp_limit(limit, default=15, max_limit=100)

        if normalized_kind == "nearby":
            return await self._search_nearby(
                query=query,
                lat=lat,
                lon=lon,
                max_distance_m=max_distance_m,
                modes=modes,
                limit=capped_limit,
            )

        if lat is not None or lon is not None or modes is not None:
            raise ValueError("lat, lon, and modes apply only when kind='nearby'.")

        cleaned_query = clean_str(query)
        if not cleaned_query:
            raise ValueError(f"query is required when kind={normalized_kind!r}.")

        endpoint = _TEXT_SEARCH_ENDPOINTS[normalized_kind]
        items = await self._post_text_search(endpoint, cleaned_query, max_result=capped_limit)

        results: list[dict[str, Any]] = []
        for item in items[:capped_limit]:
            if normalized_kind == "stops":
                results.append(
                    {
                        "code": clean_str(item.get("code")),
                        "name": clean_str(item.get("stopArea")) or clean_str(item.get("name")) or "",
                        "lat": to_float(item.get("y")),
                        "lon": to_float(item.get("x")),
                    }
                )
            elif normalized_kind == "lines":
                results.append(
                    {
                        "code": clean_str(item.get("code")),
                        "label": clean_str(item.get("label")) or "",
                        "line": clean_str(item.get("line")),
                    }
                )
            else:
                entry: dict[str, Any] = {
                    "name": clean_str(item.get("locality")) or clean_str(item.get("name")) or "",
                }
                lat_val = to_float(item.get("y"))
                lon_val = to_float(item.get("x"))
                if lat_val is not None and lon_val is not None:
                    entry["lat"] = lat_val
                    entry["lon"] = lon_val
                results.append(entry)

        return {
            "source": "muoversi",
            "kind": normalized_kind,
            "query": cleaned_query,
            "count": len(results),
            "results": results,
        }

    async def get_stop_timetable(
        self,
        stop: str,
        *,
        lat: float | None = None,
        lon: float | None = None,
        date: str | None = None,
        time: str | None = None,
        modes: Sequence[str | int] | None = None,
        max_distance_m: int = 500,
        limit: int = 25,
    ) -> dict[str, Any]:
        """Get upcoming departures at any Lombardia stop (uses singular 'option' & 'fromDate')."""
        if not isinstance(stop, str):
            raise ValueError(f"stop must be a string, got {stop!r}.")
        capped_limit = clamp_limit(limit, default=25, max_limit=100)
        clamped_distance_m = _clamp_max_distance_m(max_distance_m, default=500)
        normalized_modes = normalize_modes(modes)
        date_str, time_str = _format_muoversi_date_time(date, time)
        resolved = await self._resolve_location(stop, lat, lon, fallback_localities=False)

        payload = {
            "stop": resolved["name"],
            "x": resolved["x"],
            "y": resolved["y"],
            "rifDate": "0",
            "fromDate": date_str,
            "when": time_str,
            "option": normalized_modes,
            "maxDistance": str(clamped_distance_m),
        }
        raw = await self._http.post_json(
            f"{BASE_URL}/stopsTimeTables",
            source="muoversi",
            json_body=payload,
        )
        if not isinstance(raw, list):
            raise UpstreamError(
                source="muoversi",
                message="Unexpected non-list payload from Muoversi /stopsTimeTables.",
            )

        departures: list[dict[str, Any]] = []
        for item in raw:
            if len(departures) >= capped_limit:
                break
            if not isinstance(item, dict):
                continue
            tcode = clean_str(item.get("transport")) or ""
            principal_val = item.get("principalStops")
            principal_raw: list[Any] = principal_val if isinstance(principal_val, list) else []
            stops_val = item.get("stops")
            stops_raw: list[Any] = stops_val if isinstance(stops_val, list) else []
            principal_stops: list[dict[str, str]] = []
            for s in principal_raw:
                if len(principal_stops) >= 5:
                    break
                if not isinstance(s, dict):
                    continue
                principal_stops.append(
                    {
                        "time": clean_str(s.get("time")) or "",
                        "stop": clean_str(s.get("stop")) or "",
                    }
                )
            # Live Muoversi /stopsTimeTables uses "start" for the terminus/destination name.
            destination: str | None = clean_str(item.get("start"))
            if destination is None:
                for s in reversed(principal_raw):
                    if isinstance(s, dict) and (stop_name := clean_str(s.get("stop"))):
                        destination = stop_name
                        break
            if destination is None:
                for s in reversed(stops_raw):
                    if isinstance(s, dict) and (stop_name := clean_str(s.get("stop"))):
                        destination = stop_name
                        break

            departures.append(
                {
                    "time": clean_str(item.get("time")) or "",
                    "line": clean_str(item.get("line")) or "",
                    "transport": TRANSPORT_CODE_TO_NAME.get(tcode, tcode or None),
                    "destination": destination,
                    "note": clean_str(item.get("note")),
                    "principal_stops": principal_stops,
                }
            )

        return {
            "source": "muoversi",
            "stop": resolved["name"],
            "lat": to_float(resolved["y"]),
            "lon": to_float(resolved["x"]),
            "date": date_str,
            "time": time_str,
            "count": len(departures),
            "total_available": len(raw),
            "departures": departures,
        }

    async def plan_trip(
        self,
        origin: str,
        destination: str,
        *,
        origin_lat: float | None = None,
        origin_lon: float | None = None,
        destination_lat: float | None = None,
        destination_lon: float | None = None,
        date: str | None = None,
        time: str | None = None,
        arrival_mode: bool = False,
        modes: Sequence[str | int] | None = None,
        max_distance_m: int = 1000,
        limit: int = 5,
    ) -> dict[str, Any]:
        """Plan intermodal trips across all Lombardia TPL agencies (uses 'date' & plural 'options')."""
        if not isinstance(origin, str):
            raise ValueError(f"origin must be a string, got {origin!r}.")
        if not isinstance(destination, str):
            raise ValueError(f"destination must be a string, got {destination!r}.")
        capped_limit = clamp_limit(limit, default=5, max_limit=20)
        clamped_distance_m = _clamp_max_distance_m(max_distance_m, default=1000)
        normalized_modes = normalize_modes(modes)
        date_str, time_str = _format_muoversi_date_time(date, time)

        # Validate both endpoints synchronously before launching concurrent HTTP lookups.
        origin_coords = validate_coords(origin_lat, origin_lon, required=False)
        dest_coords = validate_coords(destination_lat, destination_lon, required=False)
        origin_cleaned = origin.strip()
        dest_cleaned = destination.strip()
        if (not origin_cleaned and origin_coords is None) or (not dest_cleaned and dest_coords is None):
            raise ValueError("Location query must not be empty.")

        orig, dest = await asyncio.gather(
            self._resolve_location(origin, origin_lat, origin_lon, fallback_localities=True),
            self._resolve_location(destination, destination_lat, destination_lon, fallback_localities=True),
        )

        payload = {
            "from": orig["name"],
            "fromX": orig["x"],
            "fromY": orig["y"],
            "to": dest["name"],
            "toX": dest["x"],
            "toY": dest["y"],
            "rifDate": "1" if arrival_mode else "0",
            "date": date_str,
            "when": time_str,
            "options": normalized_modes,
            "maxDistance": str(clamped_distance_m),
        }
        raw = await self._http.post_json(
            f"{BASE_URL}/solutions",
            source="muoversi",
            json_body=payload,
        )
        if not isinstance(raw, list):
            raise UpstreamError(
                source="muoversi",
                message="Unexpected non-list payload from Muoversi /solutions.",
            )

        itineraries: list[dict[str, Any]] = []
        for sol in raw:
            if len(itineraries) >= capped_limit:
                break
            if not isinstance(sol, dict):
                continue
            sections_val = sol.get("sections")
            sections: list[Any] = sections_val if isinstance(sections_val, list) else []
            legs: list[dict[str, Any]] = []
            for sec in sections:
                if not isinstance(sec, dict):
                    continue
                tcode = clean_str(sec.get("transport")) or ""
                tdesc = clean_str(sec.get("transportDescription")) or ""
                mode = _normalize_leg_mode(tcode, tdesc)
                raw_stops_val = sec.get("stops")
                raw_stops: list[Any] = raw_stops_val if isinstance(raw_stops_val, list) else []
                legs.append(
                    {
                        "mode": mode,
                        "transport_description": tdesc or None,
                        "line": clean_str(sec.get("line")),
                        "manager": clean_str(sec.get("manager")),
                        "departure": clean_str(sec.get("departure")) or "",
                        "departure_time": clean_str(sec.get("departureTime")) or "",
                        "arrival": clean_str(sec.get("arrival")) or "",
                        "arrival_time": clean_str(sec.get("arrivalTime")) or "",
                        "duration": clean_str(sec.get("duration")),
                        "stops_count": sum(1 for s in raw_stops if isinstance(s, dict)),
                        "note": clean_str(sec.get("note")),
                    }
                )

            itineraries.append(
                {
                    "departure": clean_str(sol.get("departure")) or "",
                    "departure_time": clean_str(sol.get("departureTime")) or "",
                    "arrival": clean_str(sol.get("arrival")) or "",
                    "arrival_time": clean_str(sol.get("arrivalTime")) or "",
                    "duration": clean_str(sol.get("duration")),
                    "changes": to_int(sol.get("exchangesNumber")),
                    "transports": clean_str(sol.get("transports")),
                    "legs": legs,
                }
            )

        return {
            "source": "muoversi",
            "origin": orig["name"],
            "destination": dest["name"],
            "date": date_str,
            "time": time_str,
            "mode": "arrival" if arrival_mode else "departure",
            "count": len(itineraries),
            "total_available": len(raw),
            "itineraries": itineraries,
        }

    async def get_notices(self, *, limit: int = 10) -> dict[str, Any]:
        """Fetch official Regione Lombardia Muoversi service notices."""
        capped_limit = clamp_limit(limit, default=10, max_limit=100)
        raw = self._http.cache.get(_INFO_CACHE_KEY)
        from_cache = raw is not None
        if not from_cache:
            raw = await self._http.get_json(
                f"{BASE_URL}/info",
                source="muoversi",
                cache_ttl=None,
            )

        if isinstance(raw, dict):
            if "notices" in raw and raw["notices"] is not None and not isinstance(raw["notices"], list):
                raise UpstreamError(
                    source="muoversi",
                    message="Unexpected 'notices' format in Muoversi /info payload; expected a list.",
                )
            raw_notices = raw.get("notices") or []
        elif isinstance(raw, list):
            raw_notices = raw
        else:
            raise UpstreamError(
                source="muoversi",
                message="Unexpected payload format from Muoversi /info; expected object or list.",
            )

        if not from_cache:
            self._http.cache.set(_INFO_CACHE_KEY, raw, 300.0)

        notices: list[dict[str, str]] = []
        for item in raw_notices:
            if len(notices) >= capped_limit:
                break
            if not isinstance(item, dict):
                continue
            notices.append(
                {
                    "title": clean_str(item.get("title")) or "",
                    "text": clean_str(item.get("description")) or clean_str(item.get("text")) or "",
                }
            )

        return {
            "source": "muoversi",
            "count": len(notices),
            "notices": notices,
        }


__all__ = [
    "BASE_URL",
    "DEFAULT_MODE_CODES",
    "TRANSPORT_CODE_TO_NAME",
    "TRANSPORT_MODES",
    "MuoversiClient",
    "normalize_modes",
]
