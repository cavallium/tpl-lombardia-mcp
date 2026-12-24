"""Client for Regione Lombardia Muoversi in Lombardia official /planner/api."""

from __future__ import annotations

import asyncio
from datetime import datetime
from typing import Any

from .http_client import HttpClient, UpstreamError, fold_text, rome_now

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


def normalize_modes(modes: list[str] | None) -> list[str]:
    """Normalize friendly mode names or numeric codes ('1'..'6') to Muoversi mode codes."""
    if not modes:
        return list(DEFAULT_MODE_CODES)

    normalized: list[str] = []
    seen: set[str] = set()
    for raw in modes:
        token = str(raw).strip().lower()
        if not token:
            continue
        if token in TRANSPORT_CODE_TO_NAME:
            code = token
        elif token in _MODE_ALIASES:
            code = _MODE_ALIASES[token]
        else:
            valid = ", ".join(sorted(TRANSPORT_MODES))
            raise ValueError(
                f"Unknown transport mode {raw!r}. Expected one of: {valid}, or codes '1'..'6'."
            )
        if code not in seen:
            seen.add(code)
            normalized.append(code)

    return normalized or list(DEFAULT_MODE_CODES)


def _format_muoversi_date_time(date_str: str | None, time_str: str | None) -> tuple[str, str]:
    now = rome_now()
    if date_str is not None and date_str.strip():
        raw_date = date_str.strip()
        parsed_date = None
        for fmt in ("%d/%m/%Y", "%Y-%m-%d"):
            try:
                parsed_date = datetime.strptime(raw_date, fmt).date()
                break
            except ValueError:
                continue
        if parsed_date is None:
            raise ValueError(f"Invalid date {date_str!r}; expected DD/MM/YYYY or YYYY-MM-DD.")
        out_date = parsed_date.strftime("%d/%m/%Y")
    else:
        out_date = now.strftime("%d/%m/%Y")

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
        out_time = parsed_time.strftime("%H:%M")
    else:
        out_time = now.strftime("%H:%M")

    return out_date, out_time


def _to_float(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _to_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _clean_str(value: Any) -> str:
    if value is None:
        return ""
    return str(value).strip()


class MuoversiClient:
    """Async client for Muoversi in Lombardia official intermodal planner & timetables API."""

    BASE_URL = BASE_URL

    def __init__(self, http: HttpClient) -> None:
        self._http = http

    async def _query_stops_area(self, text: str, max_result: int = 5) -> list[dict[str, Any]]:
        data = await self._http.post_json(
            f"{BASE_URL}/stopsArea",
            source="muoversi",
            json_body={"text": text, "maxResult": max_result},
        )
        return [item for item in data if isinstance(item, dict)] if isinstance(data, list) else []

    async def _query_localities(self, text: str, max_result: int = 5) -> list[dict[str, Any]]:
        data = await self._http.post_json(
            f"{BASE_URL}/localities",
            source="muoversi",
            json_body={"text": text, "maxResult": max_result},
        )
        return [item for item in data if isinstance(item, dict)] if isinstance(data, list) else []

    @staticmethod
    def _pick_best_stop_with_coords(
        query: str,
        candidates: list[dict[str, Any]],
    ) -> dict[str, str] | None:
        q_fold = fold_text(query)
        with_coords = [
            c
            for c in candidates
            if _clean_str(c.get("x")) and _clean_str(c.get("y"))
        ]
        if not with_coords:
            return None

        best = None
        for cand in with_coords:
            name = _clean_str(cand.get("stopArea") or cand.get("name"))
            if fold_text(name) == q_fold:
                best = cand
                break
        if best is None:
            best = with_coords[0]

        return {
            "name": _clean_str(best.get("stopArea") or best.get("name") or query),
            "x": _clean_str(best.get("x")),
            "y": _clean_str(best.get("y")),
        }

    async def _resolve_location(
        self,
        query: str,
        lat: float | None,
        lon: float | None,
        *,
        fallback_localities: bool = True,
    ) -> dict[str, str]:
        cleaned = query.strip()
        if not cleaned:
            raise ValueError("Location query must not be empty.")
        if (lat is None) != (lon is None):
            raise ValueError("Both lat and lon must be provided together when specifying coordinates.")
        if lat is not None and lon is not None:
            return {"name": cleaned, "x": str(lon), "y": str(lat)}

        stop_candidates = await self._query_stops_area(cleaned, max_result=5)
        picked = self._pick_best_stop_with_coords(cleaned, stop_candidates)
        if picked is not None:
            return picked

        if fallback_localities:
            localities = await self._query_localities(cleaned, max_result=5)
            for loc in localities:
                loc_name = _clean_str(loc.get("locality") or loc.get("name"))
                x_val = _clean_str(loc.get("x"))
                y_val = _clean_str(loc.get("y"))
                if x_val and y_val:
                    return {"name": loc_name or cleaned, "x": x_val, "y": y_val}
                if loc_name and fold_text(loc_name) != fold_text(cleaned):
                    retry_candidates = await self._query_stops_area(loc_name, max_result=5)
                    picked = self._pick_best_stop_with_coords(loc_name, retry_candidates)
                    if picked is not None:
                        return picked

        raise UpstreamError(
            source="muoversi",
            message=f"Could not resolve coordinates for '{cleaned}'.",
            hint="Use search_lombardia_stops or supply explicit lat/lon coordinates.",
        )

    async def search(
        self,
        *,
        query: str | None = None,
        kind: str = "stops",
        lat: float | None = None,
        lon: float | None = None,
        max_distance_m: int = 500,
        modes: list[str] | None = None,
        limit: int = 15,
    ) -> dict[str, Any]:
        """Search Lombardia stops, lines, localities, or stops nearby coordinates."""
        normalized_kind = kind.strip().lower()
        if normalized_kind not in _VALID_SEARCH_KINDS:
            valid = ", ".join(sorted(_VALID_SEARCH_KINDS))
            raise ValueError(f"Invalid kind {kind!r}; expected one of: {valid}.")

        capped_limit = max(1, min(limit, 100))

        if normalized_kind == "nearby":
            if lat is None or lon is None:
                raise ValueError("lat and lon are required when kind='nearby'.")
            clamped_distance_m = max(1, int(max_distance_m))
            date_str, time_str = _format_muoversi_date_time(None, None)
            payload = {
                "stop": _clean_str(query) or "Coordinate",
                "x": str(lon),
                "y": str(lat),
                "rifDate": "0",
                "fromDate": date_str,
                "when": time_str,
                "options": normalize_modes(modes),
                "maxDistance": str(clamped_distance_m),
            }
            data = await self._http.post_json(
                f"{BASE_URL}/searchNearby",
                source="muoversi",
                json_body=payload,
            )
            raw_stops = data.get("stops") if isinstance(data, dict) and isinstance(data.get("stops"), list) else []
            results: list[dict[str, Any]] = []
            for item in raw_stops[:capped_limit]:
                if not isinstance(item, dict):
                    continue
                tcode = _clean_str(item.get("transportClass"))
                results.append(
                    {
                        "id": _clean_str(item.get("id")) or None,
                        "name": _clean_str(item.get("name")),
                        "lines": list(item.get("line") or []) if isinstance(item.get("line"), list) else [],
                        "transport": TRANSPORT_CODE_TO_NAME.get(tcode, tcode or None),
                        "transport_code": tcode or None,
                        "lat": _to_float(item.get("y")),
                        "lon": _to_float(item.get("x")),
                    }
                )
            return {
                "source": "muoversi",
                "kind": "nearby",
                "lat": lat,
                "lon": lon,
                "max_distance_m": clamped_distance_m,
                "count": len(results),
                "results": results,
            }

        cleaned_query = _clean_str(query)
        if not cleaned_query:
            raise ValueError(f"query is required when kind={normalized_kind!r}.")

        endpoint_map = {
            "stops": "stopsArea",
            "lines": "lines",
            "localities": "localities",
        }
        raw = await self._http.post_json(
            f"{BASE_URL}/{endpoint_map[normalized_kind]}",
            source="muoversi",
            json_body={"text": cleaned_query, "maxResult": capped_limit},
        )
        raw_list = raw if isinstance(raw, list) else []

        results = []
        for item in raw_list[:capped_limit]:
            if not isinstance(item, dict):
                continue
            if normalized_kind == "stops":
                results.append(
                    {
                        "code": _clean_str(item.get("code")) or None,
                        "name": _clean_str(item.get("stopArea") or item.get("name")),
                        "lat": _to_float(item.get("y")),
                        "lon": _to_float(item.get("x")),
                    }
                )
            elif normalized_kind == "lines":
                results.append(
                    {
                        "code": _clean_str(item.get("code")) or None,
                        "label": _clean_str(item.get("label")),
                        "line": _clean_str(item.get("line")) or None,
                    }
                )
            else:
                entry: dict[str, Any] = {
                    "name": _clean_str(item.get("locality") or item.get("name")),
                }
                lat_val = _to_float(item.get("y"))
                lon_val = _to_float(item.get("x"))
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
        modes: list[str] | None = None,
        max_distance_m: int = 500,
        limit: int = 25,
    ) -> dict[str, Any]:
        """Get upcoming departures at any Lombardia stop (uses singular 'option' & 'fromDate')."""
        capped_limit = max(1, min(limit, 100))
        date_str, time_str = _format_muoversi_date_time(date, time)
        resolved = await self._resolve_location(stop, lat, lon, fallback_localities=False)

        payload = {
            "stop": resolved["name"],
            "x": resolved["x"],
            "y": resolved["y"],
            "rifDate": "0",
            "fromDate": date_str,
            "when": time_str,
            "option": normalize_modes(modes),
            "maxDistance": str(max(1, max_distance_m)),
        }
        raw = await self._http.post_json(
            f"{BASE_URL}/stopsTimeTables",
            source="muoversi",
            json_body=payload,
        )
        raw_list = raw if isinstance(raw, list) else []

        departures: list[dict[str, Any]] = []
        for item in raw_list[:capped_limit]:
            if not isinstance(item, dict):
                continue
            tcode = _clean_str(item.get("transport"))
            principal_raw = item.get("principalStops") if isinstance(item.get("principalStops"), list) else []
            stops_raw = item.get("stops") if isinstance(item.get("stops"), list) else []
            principal_stops = [
                {"time": _clean_str(s.get("time")), "stop": _clean_str(s.get("stop"))}
                for s in principal_raw[:5]
                if isinstance(s, dict)
            ]
            # Live Muoversi /stopsTimeTables uses "start" for the terminus/destination name.
            destination: str | None = _clean_str(item.get("start")) or None
            if destination is None and principal_raw and isinstance(principal_raw[-1], dict):
                destination = _clean_str(principal_raw[-1].get("stop")) or None
            if destination is None and stops_raw and isinstance(stops_raw[-1], dict):
                destination = _clean_str(stops_raw[-1].get("stop")) or None

            departures.append(
                {
                    "time": _clean_str(item.get("time")),
                    "line": _clean_str(item.get("line")),
                    "transport": TRANSPORT_CODE_TO_NAME.get(tcode, tcode or None),
                    "destination": destination,
                    "note": _clean_str(item.get("note")) or None,
                    "principal_stops": principal_stops,
                }
            )

        return {
            "source": "muoversi",
            "stop": resolved["name"],
            "lat": _to_float(resolved["y"]),
            "lon": _to_float(resolved["x"]),
            "date": date_str,
            "time": time_str,
            "count": len(departures),
            "total_available": len(raw_list),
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
        modes: list[str] | None = None,
        max_distance_m: int = 1000,
        limit: int = 5,
    ) -> dict[str, Any]:
        """Plan intermodal trips across all Lombardia TPL agencies (uses 'date' & plural 'options')."""
        capped_limit = max(1, min(limit, 20))
        date_str, time_str = _format_muoversi_date_time(date, time)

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
            "options": normalize_modes(modes),
            "maxDistance": str(max(1, max_distance_m)),
        }
        raw = await self._http.post_json(
            f"{BASE_URL}/solutions",
            source="muoversi",
            json_body=payload,
        )
        raw_list = raw if isinstance(raw, list) else []

        itineraries: list[dict[str, Any]] = []
        for sol in raw_list[:capped_limit]:
            if not isinstance(sol, dict):
                continue
            sections = sol.get("sections") if isinstance(sol.get("sections"), list) else []
            legs: list[dict[str, Any]] = []
            for sec in sections:
                if not isinstance(sec, dict):
                    continue
                tcode = _clean_str(sec.get("transport"))
                tdesc = _clean_str(sec.get("transportDescription"))
                mode = TRANSPORT_CODE_TO_NAME.get(tcode) or (tdesc.lower() if tdesc else "walk")
                raw_stops = sec.get("stops") if isinstance(sec.get("stops"), list) else []
                legs.append(
                    {
                        "mode": mode,
                        "transport_description": tdesc or None,
                        "line": _clean_str(sec.get("line")) or None,
                        "manager": _clean_str(sec.get("manager")) or None,
                        "departure": _clean_str(sec.get("departure")),
                        "departure_time": _clean_str(sec.get("departureTime")),
                        "arrival": _clean_str(sec.get("arrival")),
                        "arrival_time": _clean_str(sec.get("arrivalTime")),
                        "duration": _clean_str(sec.get("duration")) or None,
                        "stops_count": len(raw_stops),
                        "note": _clean_str(sec.get("note")) or None,
                    }
                )

            itineraries.append(
                {
                    "departure": _clean_str(sol.get("departure")),
                    "departure_time": _clean_str(sol.get("departureTime")),
                    "arrival": _clean_str(sol.get("arrival")),
                    "arrival_time": _clean_str(sol.get("arrivalTime")),
                    "duration": _clean_str(sol.get("duration")) or None,
                    "changes": _to_int(sol.get("exchangesNumber")),
                    "transports": _clean_str(sol.get("transports")) or None,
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
            "total_available": len(raw_list),
            "itineraries": itineraries,
        }

    async def get_notices(self, *, limit: int = 10) -> dict[str, Any]:
        """Fetch official Regione Lombardia Muoversi service notices (DC-R2 contract)."""
        capped_limit = max(0, limit)
        raw = await self._http.get_json(
            f"{BASE_URL}/info",
            source="muoversi",
            cache_ttl=300.0,
        )
        if isinstance(raw, dict):
            raw_notices = raw.get("notices") if isinstance(raw.get("notices"), list) else []
        elif isinstance(raw, list):
            raw_notices = raw
        else:
            raw_notices = []

        notices: list[dict[str, str]] = []
        for item in raw_notices[:capped_limit]:
            if not isinstance(item, dict):
                continue
            notices.append(
                {
                    "title": _clean_str(item.get("title")),
                    "text": _clean_str(item.get("description") or item.get("text")),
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
    "MuoversiClient",
    "TRANSPORT_CODE_TO_NAME",
    "TRANSPORT_MODES",
    "normalize_modes",
]
