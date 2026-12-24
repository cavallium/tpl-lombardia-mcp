"""Real-time bus & micromobility clients: BusOne Lombardia GTFS-RT, APAM Mantova, and BikeMi GBFS."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from datetime import datetime
from typing import Any

from .config import BUSONE_RT_FEEDS
from .http_client import HttpClient, UpstreamError, fold_text, haversine_km, rome_now

APAM_AUTOCOMPLETE_URL = "https://www.apam.it/it/autocomplete-stop"
APAM_INCOMING_TRIPS_URL = "https://www.apam.it/it/mappa/get-incoming-trips"
BIKEMI_STATION_INFO_URL = "https://gbfs.urbansharing.com/bikemi.com/station_information.json"
BIKEMI_STATION_STATUS_URL = "https://gbfs.urbansharing.com/bikemi.com/station_status.json"

_VALID_BUSONE_DATA_TYPES = ("both", "trip_updates", "vehicle_positions")
_APAM_HEADERS = {"X-Requested-With": "XMLHttpRequest"}


def _get_field(mapping: Mapping[str, Any], *keys: str, default: Any = None) -> Any:
    for key in keys:
        if key in mapping and mapping[key] is not None:
            return mapping[key]
    return default


def _as_str(val: Any) -> str | None:
    if val is None:
        return None
    text = str(val).strip()
    return text if text else None


def _as_int(val: Any) -> int | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        return int(val)
    except (TypeError, ValueError):
        return None


def _as_float(val: Any) -> float | None:
    if isinstance(val, (list, tuple)):
        if len(val) != 1:
            return None
        val = val[0]
    if val is None or isinstance(val, bool):
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _extract_apam_trips(incoming_raw: Any) -> list[Mapping[str, Any]]:
    """Extract flat trip dicts from APAM responses (both route-group buckets and flat lists)."""
    candidates: list[Any]
    if isinstance(incoming_raw, list):
        candidates = incoming_raw
    elif isinstance(incoming_raw, Mapping):
        extracted = _get_field(incoming_raw, "trips", "results", "data", "incomingTrips")
        candidates = list(extracted) if isinstance(extracted, list) else []
    else:
        return []

    has_buckets = any(
        isinstance(item, Mapping) and isinstance(item.get("trips"), list)
        for item in candidates
    )
    if not has_buckets:
        return [item for item in candidates if isinstance(item, Mapping)]

    all_bucket = next(
        (
            item
            for item in candidates
            if isinstance(item, Mapping)
            and isinstance(item.get("trips"), list)
            and (_as_str(item.get("key")) or "").casefold() == "0000all"
        ),
        None,
    )
    if all_bucket is not None:
        source_trips: list[Any] = list(all_bucket["trips"])
    else:
        source_trips = []
        for bucket in candidates:
            if isinstance(bucket, Mapping) and isinstance(bucket.get("trips"), list):
                source_trips.extend(bucket["trips"])

    deduped: list[Mapping[str, Any]] = []
    seen_ids: set[str] = set()
    for trip in source_trips:
        if not isinstance(trip, Mapping):
            continue
        dedup_key = _as_str(_get_field(trip, "tripid", "tripId", "courseId"))
        if dedup_key is not None:
            if dedup_key in seen_ids:
                continue
            seen_ids.add(dedup_key)
        deduped.append(trip)
    return deduped


def _normalize_apam_date(date_val: str | None, default_dt: datetime) -> str:
    """Validate and normalize optional APAM date (YYYY-MM-DD or DD/MM/YYYY) to DD/MM/YYYY."""
    if date_val is None or not date_val.strip():
        return default_dt.strftime("%d/%m/%Y")
    raw = date_val.strip()
    for fmt in ("%Y-%m-%d", "%d/%m/%Y"):
        try:
            return datetime.strptime(raw, fmt).strftime("%d/%m/%Y")
        except ValueError:
            continue
    raise ValueError(f"Invalid date {date_val!r}; expected YYYY-MM-DD or DD/MM/YYYY.")


def _normalize_apam_time(time_val: str | None, default_dt: datetime) -> str:
    """Validate and normalize optional APAM time (HH:MM or HH:MM:SS) to HH:MM."""
    if time_val is None or not time_val.strip():
        return default_dt.strftime("%H:%M")
    raw = time_val.strip()
    for fmt in ("%H:%M", "%H:%M:%S"):
        try:
            return datetime.strptime(raw, fmt).strftime("%H:%M")
        except ValueError:
            continue
    raise ValueError(f"Invalid time {time_val!r}; expected HH:MM or HH:MM:SS.")


def _format_apam_arrival(arrival_raw: Any) -> tuple[str | None, str | None]:
    """Format APAM arrivalTime ({h, i, s} interval or string) into (arrival_time, countdown_str)."""
    if isinstance(arrival_raw, Mapping):
        hours = _as_int(arrival_raw.get("h")) or 0
        minutes = _as_int(arrival_raw.get("i")) or 0
        seconds = _as_int(arrival_raw.get("s")) or 0
        arrival_str = f"{hours:02d}:{minutes:02d}:{seconds:02d}"
        if hours > 0:
            countdown = f"{hours}h {minutes}m"
        elif minutes > 0:
            countdown = f"{minutes} min"
        elif seconds > 0:
            countdown = f"{seconds}s"
        else:
            countdown = "now"
        return arrival_str, countdown
    if arrival_raw is not None:
        text = str(arrival_raw).strip()
        return (text or None), (text or None)
    return None, None


def _parse_trip_updates(
    payload: Any,
    *,
    route_filter: str | None,
    stop_filter: str | None,
    trip_filter: str | None,
) -> tuple[list[dict[str, Any]], Any]:
    if not isinstance(payload, Mapping):
        return [], None

    header = payload.get("header")
    feed_ts = _get_field(header, "timestamp") if isinstance(header, Mapping) else None
    entities = _get_field(payload, "entity", "entities") or []
    if not isinstance(entities, list):
        return [], feed_ts

    matched: list[dict[str, Any]] = []
    for entity in entities:
        if not isinstance(entity, Mapping):
            continue
        tu = _get_field(entity, "trip_update", "tripUpdate")
        if not isinstance(tu, Mapping):
            continue

        trip = tu.get("trip") if isinstance(tu.get("trip"), Mapping) else {}
        vehicle = tu.get("vehicle") if isinstance(tu.get("vehicle"), Mapping) else {}

        trip_id_val = _as_str(_get_field(trip, "trip_id", "tripId"))
        route_id_val = _as_str(_get_field(trip, "route_id", "routeId"))

        if route_filter and route_filter not in (route_id_val or "").casefold():
            continue
        if trip_filter and (trip_id_val or "").casefold() != trip_filter:
            continue

        raw_stus = _get_field(tu, "stop_time_update", "stopTimeUpdate") or []
        projected_stus: list[dict[str, Any]] = []
        omitted_no_data_stops = 0
        if isinstance(raw_stus, list):
            for stu in raw_stus:
                if not isinstance(stu, Mapping):
                    continue
                stu_stop_id = _as_str(_get_field(stu, "stop_id", "stopId"))
                if stop_filter and (stu_stop_id or "").casefold() != stop_filter:
                    continue
                arrival = stu.get("arrival") if isinstance(stu.get("arrival"), Mapping) else {}
                departure = stu.get("departure") if isinstance(stu.get("departure"), Mapping) else {}
                arrival_delay = _as_int(arrival.get("delay"))
                arrival_time = _as_int(arrival.get("time"))
                departure_delay = _as_int(departure.get("delay"))
                departure_time = _as_int(departure.get("time"))
                stu_sched = _get_field(stu, "schedule_relationship", "scheduleRelationship")

                is_empty_no_data = (
                    isinstance(stu_sched, str)
                    and stu_sched.strip().upper() == "NO_DATA"
                    and arrival_delay is None
                    and arrival_time is None
                    and departure_delay is None
                    and departure_time is None
                )
                if is_empty_no_data and not stop_filter:
                    omitted_no_data_stops += 1
                    continue

                stu_item: dict[str, Any] = {
                    "stop_id": stu_stop_id,
                    "stop_sequence": _as_int(_get_field(stu, "stop_sequence", "stopSequence")),
                    "arrival_delay": arrival_delay,
                    "arrival_time": arrival_time,
                    "departure_delay": departure_delay,
                    "departure_time": departure_time,
                }
                if stu_sched is not None:
                    stu_item["schedule_relationship"] = stu_sched
                projected_stus.append(stu_item)

        if stop_filter and not projected_stus:
            continue

        delay = _as_int(_get_field(tu, "delay"))
        if delay is None and projected_stus:
            first_stu = projected_stus[0]
            delay = (
                first_stu["arrival_delay"]
                if first_stu["arrival_delay"] is not None
                else first_stu["departure_delay"]
            )

        item: dict[str, Any] = {
            "entity_id": _as_str(entity.get("id")),
            "trip_id": trip_id_val,
            "route_id": route_id_val,
            "direction_id": _as_int(_get_field(trip, "direction_id", "directionId")),
            "start_time": _as_str(_get_field(trip, "start_time", "startTime")),
            "start_date": _as_str(_get_field(trip, "start_date", "startDate")),
            "vehicle_id": _as_str(vehicle.get("id")),
            "vehicle_label": _as_str(vehicle.get("label")),
            "delay": delay,
            "timestamp": _as_int(tu.get("timestamp")),
            "stop_time_updates": projected_stus,
        }
        if omitted_no_data_stops > 0:
            item["omitted_no_data_stops"] = omitted_no_data_stops
        sched_rel = _get_field(trip, "schedule_relationship", "scheduleRelationship")
        if sched_rel is not None:
            item["schedule_relationship"] = sched_rel
        matched.append(item)

    return matched, feed_ts


def _parse_vehicle_positions(
    payload: Any,
    *,
    route_filter: str | None,
    stop_filter: str | None,
    trip_filter: str | None,
    lat: float | None,
    lon: float | None,
    radius_km: float | None,
) -> tuple[list[dict[str, Any]], Any]:
    if not isinstance(payload, Mapping):
        return [], None

    header = payload.get("header")
    feed_ts = _get_field(header, "timestamp") if isinstance(header, Mapping) else None
    entities = _get_field(payload, "entity", "entities") or []
    if not isinstance(entities, list):
        return [], feed_ts

    matched: list[dict[str, Any]] = []
    for entity in entities:
        if not isinstance(entity, Mapping):
            continue
        vp = entity.get("vehicle")
        if not isinstance(vp, Mapping):
            continue

        trip = vp.get("trip") if isinstance(vp.get("trip"), Mapping) else {}
        vehicle = vp.get("vehicle") if isinstance(vp.get("vehicle"), Mapping) else {}
        position = vp.get("position") if isinstance(vp.get("position"), Mapping) else {}

        trip_id_val = _as_str(_get_field(trip, "trip_id", "tripId"))
        route_id_val = _as_str(_get_field(trip, "route_id", "routeId"))
        stop_id_val = _as_str(_get_field(vp, "stop_id", "stopId"))

        if route_filter and route_filter not in (route_id_val or "").casefold():
            continue
        if trip_filter and (trip_id_val or "").casefold() != trip_filter:
            continue
        if stop_filter and (stop_id_val or "").casefold() != stop_filter:
            continue

        v_lat = _as_float(position.get("latitude"))
        v_lon = _as_float(position.get("longitude"))

        distance_km: float | None = None
        if lat is not None and lon is not None:
            if v_lat is None or v_lon is None:
                continue
            distance_km = round(haversine_km(lat, lon, v_lat, v_lon), 3)
            if radius_km is not None and distance_km > radius_km:
                continue

        item: dict[str, Any] = {
            "entity_id": _as_str(entity.get("id")),
            "trip_id": trip_id_val,
            "route_id": route_id_val,
            "direction_id": _as_int(_get_field(trip, "direction_id", "directionId")),
            "vehicle_id": _as_str(vehicle.get("id")),
            "vehicle_label": _as_str(vehicle.get("label")),
            "license_plate": _as_str(_get_field(vehicle, "license_plate", "licensePlate")),
            "lat": v_lat,
            "lon": v_lon,
            "bearing": _as_float(position.get("bearing")),
            "speed": _as_float(position.get("speed")),
            "stop_id": stop_id_val,
            "current_stop_sequence": _as_int(
                _get_field(vp, "current_stop_sequence", "currentStopSequence")
            ),
            "current_status": _get_field(vp, "current_status", "currentStatus"),
            "occupancy_status": _get_field(vp, "occupancy_status", "occupancyStatus"),
            "timestamp": _as_int(vp.get("timestamp")),
        }
        if distance_km is not None:
            item["distance_km"] = distance_km
        matched.append(item)

    if lat is not None and lon is not None:
        matched.sort(key=lambda row: row["distance_km"])

    return matched, feed_ts


class RealtimeBusesClient:
    """Client for Lombardia bus GTFS-RT (BusOne), APAM Mantova real-time, and BikeMi GBFS."""

    def __init__(self, http: HttpClient) -> None:
        self.http = http

    async def get_bus_realtime(
        self,
        operator: str,
        *,
        data_type: str = "both",
        route_id: str | None = None,
        stop_id: str | None = None,
        trip_id: str | None = None,
        lat: float | None = None,
        lon: float | None = None,
        radius_km: float | None = None,
        limit: int = 25,
    ) -> dict[str, Any]:
        """Fetch live GTFS-RT TripUpdates and/or VehiclePositions for a verified BusOne Lombardia operator."""
        slug = operator.strip().lower()
        spec = BUSONE_RT_FEEDS.get(slug)
        if spec is None:
            valid_ops = ", ".join(BUSONE_RT_FEEDS.keys())
            raise UpstreamError(
                source="busone",
                message=f"Unknown BusOne Lombardia bus operator: {operator!r}.",
                hint=f"Valid operators: {valid_ops}",
            )

        dtype = data_type.strip().lower()
        if dtype not in _VALID_BUSONE_DATA_TYPES:
            raise UpstreamError(
                source="busone",
                message=f"Invalid data_type: {data_type!r}.",
                hint=f"Valid data_type values: {', '.join(_VALID_BUSONE_DATA_TYPES)}",
            )

        if (lat is None) != (lon is None):
            raise UpstreamError(
                source="busone",
                message="Both lat and lon must be provided together for proximity filtering.",
            )
        if radius_km is not None and radius_km < 0:
            raise UpstreamError(
                source="busone",
                message=f"radius_km must be >= 0, got {radius_km}.",
            )

        effective_limit = max(1, int(limit))
        headers = self.http.busone_headers()

        route_filter = route_id.strip().casefold() if route_id and route_id.strip() else None
        stop_filter = stop_id.strip().casefold() if stop_id and stop_id.strip() else None
        trip_filter = trip_id.strip().casefold() if trip_id and trip_id.strip() else None

        want_tu = dtype in ("both", "trip_updates")
        want_vp = dtype in ("both", "vehicle_positions")

        tu_payload: Any = None
        vp_payload: Any = None
        errors: list[dict[str, Any]] = []

        if want_tu and want_vp:
            tu_res, vp_res = await asyncio.gather(
                self.http.get_json(
                    spec.trip_updates_url,
                    source=f"busone:{slug}:trip_updates",
                    headers=headers,
                    cache_ttl=20.0,
                ),
                self.http.get_json(
                    spec.vehicle_positions_url,
                    source=f"busone:{slug}:vehicle_positions",
                    headers=headers,
                    cache_ttl=20.0,
                ),
                return_exceptions=True,
            )
            for outcome in (tu_res, vp_res):
                if isinstance(outcome, BaseException) and not isinstance(outcome, Exception):
                    raise outcome
            if isinstance(tu_res, Exception) and isinstance(vp_res, Exception):
                if isinstance(tu_res, UpstreamError):
                    raise tu_res
                raise UpstreamError(
                    source=f"busone:{slug}",
                    message=f"Failed fetching both BusOne feeds: {tu_res}",
                )
            if isinstance(tu_res, Exception):
                errors.append(
                    tu_res.to_dict()
                    if isinstance(tu_res, UpstreamError)
                    else {"source": f"busone:{slug}:trip_updates", "error": str(tu_res)}
                )
            else:
                tu_payload = tu_res
            if isinstance(vp_res, Exception):
                errors.append(
                    vp_res.to_dict()
                    if isinstance(vp_res, UpstreamError)
                    else {"source": f"busone:{slug}:vehicle_positions", "error": str(vp_res)}
                )
            else:
                vp_payload = vp_res
        elif want_tu:
            tu_payload = await self.http.get_json(
                spec.trip_updates_url,
                source=f"busone:{slug}:trip_updates",
                headers=headers,
                cache_ttl=20.0,
            )
        else:
            vp_payload = await self.http.get_json(
                spec.vehicle_positions_url,
                source=f"busone:{slug}:vehicle_positions",
                headers=headers,
                cache_ttl=20.0,
            )

        result: dict[str, Any] = {
            "operator": spec.slug,
            "operator_name": spec.name,
            "bacino": spec.bacino,
            "data_type": dtype,
            "attribution": spec.attribution,
            "commercial_allowed": spec.commercial_allowed,
            "limit": effective_limit,
        }
        total_matched: dict[str, int] = {}
        feed_timestamps: dict[str, Any] = {}

        if want_tu:
            matched_tu, tu_ts = _parse_trip_updates(
                tu_payload,
                route_filter=route_filter,
                stop_filter=stop_filter,
                trip_filter=trip_filter,
            )
            total_matched["trip_updates"] = len(matched_tu)
            result["trip_updates"] = matched_tu[:effective_limit]
            if tu_ts is not None:
                feed_timestamps["trip_updates"] = tu_ts

        if want_vp:
            matched_vp, vp_ts = _parse_vehicle_positions(
                vp_payload,
                route_filter=route_filter,
                stop_filter=stop_filter,
                trip_filter=trip_filter,
                lat=lat,
                lon=lon,
                radius_km=radius_km,
            )
            total_matched["vehicle_positions"] = len(matched_vp)
            result["vehicle_positions"] = matched_vp[:effective_limit]
            if vp_ts is not None:
                feed_timestamps["vehicle_positions"] = vp_ts

        result["total_matched"] = total_matched
        if feed_timestamps:
            result["feed_timestamps"] = feed_timestamps
        if errors:
            result["errors"] = errors
        return result

    async def get_apam_realtime(
        self,
        stop: str,
        *,
        date: str | None = None,
        time: str | None = None,
        limit: int = 20,
    ) -> dict[str, Any]:
        """Resolve an APAM Mantova stop (name or code) and return live incoming bus countdowns."""
        stop_clean = stop.strip()
        if not stop_clean:
            raise UpstreamError(source="apam", message="Stop name or code must not be empty.")

        effective_limit = max(1, int(limit))
        now = rome_now()
        date_str = _normalize_apam_date(date, now)
        time_str = _normalize_apam_time(time, now)

        autocomplete_raw = await self.http.get_json(
            APAM_AUTOCOMPLETE_URL,
            source="apam:autocomplete",
            params={"string": stop_clean, "fastSearch": "true"},
            headers=_APAM_HEADERS,
            cache_ttl=300.0,
        )

        raw_candidates: list[Any]
        if isinstance(autocomplete_raw, Mapping):
            raw_candidates = list(autocomplete_raw.get("results") or [])
        elif isinstance(autocomplete_raw, list):
            raw_candidates = autocomplete_raw
        else:
            raw_candidates = []

        candidates: list[dict[str, Any]] = []
        seen_codes: set[str] = set()
        for entry in raw_candidates:
            if not isinstance(entry, Mapping):
                continue
            code = _as_str(_get_field(entry, "code", "id"))
            if not code:
                continue
            code_key = code.casefold()
            if code_key in seen_codes:
                continue
            seen_codes.add(code_key)
            name = _as_str(_get_field(entry, "name", "text", "description")) or code
            candidates.append(
                {
                    "code": code,
                    "name": name,
                    "description": _as_str(entry.get("description")),
                    "lat": _as_float(entry.get("lat")),
                    "lng": _as_float(entry.get("lng")),
                }
            )

        selected: dict[str, Any]
        if candidates:
            folded_query = fold_text(stop_clean)
            exact_code = next(
                (c for c in candidates if c["code"].casefold() == stop_clean.casefold()),
                None,
            )
            exact_name = next(
                (c for c in candidates if fold_text(c["name"]) == folded_query),
                None,
            )
            selected = exact_code or exact_name or candidates[0]
        else:
            selected = {
                "code": stop_clean,
                "name": stop_clean,
                "description": None,
                "lat": None,
                "lng": None,
            }

        incoming_raw = await self.http.get_json(
            APAM_INCOMING_TRIPS_URL,
            source="apam:incoming_trips",
            params={
                "stopCode": selected["code"],
                "date": date_str,
                "time": time_str,
            },
            headers=_APAM_HEADERS,
            cache_ttl=15.0,
        )

        raw_trips = _extract_apam_trips(incoming_raw)

        projected_trips: list[dict[str, Any]] = []
        for trip in raw_trips:
            arrival_time, countdown_str = _format_apam_arrival(
                _get_field(trip, "arrivalTime", "arrival_time")
            )
            trip_item: dict[str, Any] = {
                "route": _as_str(_get_field(trip, "routeShortName", "routeId", "route")),
                "route_name": _as_str(_get_field(trip, "routeLongName", "routeDescription")),
                "arrival_time": arrival_time,
                "countdown_str": countdown_str,
                "trip_id": _as_str(_get_field(trip, "tripid", "tripId", "courseId")),
            }
            direction = _as_str(_get_field(trip, "direction", "tripHeadsign", "headsign"))
            if direction is not None:
                trip_item["direction"] = direction
            projected_trips.append(trip_item)

        result: dict[str, Any] = {
            "source": "apam",
            "stop": selected,
            "date": date_str,
            "time": time_str,
            "incoming_trips": projected_trips[:effective_limit],
            "total_matched": len(projected_trips),
        }
        if len(candidates) > 1:
            result["candidate_stops"] = candidates[:10]
        return result

    async def get_bikemi_stations(
        self,
        *,
        query: str | None = None,
        lat: float | None = None,
        lon: float | None = None,
        radius_km: float = 1.0,
        limit: int = 15,
    ) -> dict[str, Any]:
        """Join BikeMi Milano GBFS station_information and station_status with query/proximity filters."""
        if (lat is None) != (lon is None):
            raise UpstreamError(
                source="bikemi",
                message="Both lat and lon must be provided together for proximity search.",
            )
        if radius_km < 0:
            raise UpstreamError(
                source="bikemi",
                message=f"radius_km must be >= 0, got {radius_km}.",
            )

        effective_limit = max(1, int(limit))
        info_payload, status_payload = await asyncio.gather(
            self.http.get_json(
                BIKEMI_STATION_INFO_URL,
                source="bikemi:station_information",
                cache_ttl=3600.0,
            ),
            self.http.get_json(
                BIKEMI_STATION_STATUS_URL,
                source="bikemi:station_status",
                cache_ttl=15.0,
            ),
        )

        info_stations = (
            info_payload.get("data", {}).get("stations", [])
            if isinstance(info_payload, Mapping)
            and isinstance(info_payload.get("data"), Mapping)
            else []
        )
        status_stations = (
            status_payload.get("data", {}).get("stations", [])
            if isinstance(status_payload, Mapping)
            and isinstance(status_payload.get("data"), Mapping)
            else []
        )

        status_by_id: dict[str, Mapping[str, Any]] = {}
        for st in status_stations:
            if isinstance(st, Mapping):
                sid = _as_str(st.get("station_id"))
                if sid is not None:
                    status_by_id[sid] = st

        folded_query = fold_text(query) if query and query.strip() else None

        matched: list[dict[str, Any]] = []
        for info in info_stations:
            if not isinstance(info, Mapping):
                continue
            sid = _as_str(info.get("station_id"))
            if sid is None:
                continue
            name = _as_str(info.get("name")) or sid
            address = _as_str(info.get("address")) or ""
            s_lat = _as_float(info.get("lat"))
            s_lon = _as_float(info.get("lon"))

            if folded_query:
                haystack = f"{fold_text(name)} {fold_text(address)}"
                if folded_query not in haystack and sid.casefold() != folded_query:
                    continue

            distance_km: float | None = None
            if lat is not None and lon is not None:
                if s_lat is None or s_lon is None:
                    continue
                distance_km = round(haversine_km(lat, lon, s_lat, s_lon), 3)
                if distance_km > radius_km:
                    continue

            st = status_by_id.get(sid, {})
            item: dict[str, Any] = {
                "station_id": sid,
                "name": name,
                "address": address,
                "lat": s_lat,
                "lon": s_lon,
                "bikes_available": _as_int(st.get("num_bikes_available")) or 0,
                "docks_available": _as_int(st.get("num_docks_available")) or 0,
                "is_renting": bool(st.get("is_renting", False)),
                "is_returning": bool(st.get("is_returning", False)),
            }
            if distance_km is not None:
                item["distance_km"] = distance_km
            vehicle_types = st.get("vehicle_types_available")
            if isinstance(vehicle_types, list) and vehicle_types:
                item["vehicle_types_available"] = vehicle_types
            matched.append(item)

        if lat is not None and lon is not None:
            matched.sort(key=lambda row: row["distance_km"])
        else:
            matched.sort(key=lambda row: fold_text(row["name"]))

        return {
            "source": "bikemi",
            "last_updated": (
                status_payload.get("last_updated") if isinstance(status_payload, Mapping) else None
            ),
            "total_matched": len(matched),
            "stations": matched[:effective_limit],
        }


__all__ = [
    "APAM_AUTOCOMPLETE_URL",
    "APAM_INCOMING_TRIPS_URL",
    "BIKEMI_STATION_INFO_URL",
    "BIKEMI_STATION_STATUS_URL",
    "RealtimeBusesClient",
]
