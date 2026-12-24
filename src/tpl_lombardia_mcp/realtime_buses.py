"""Real-time bus & micromobility clients: BusOne Lombardia GTFS-RT, APAM Mantova, and BikeMi GBFS."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from datetime import datetime, timedelta
from typing import Any

from ._utils import (
    clamp_limit,
    clean_str,
    format_error_dict,
    get_str_field,
    parse_date_rome,
    parse_time_hms,
    to_bool,
    to_float,
    to_int,
    validate_coords,
    validate_radius_km,
)
from .config import BUSONE_RT_FEEDS, ROME_TZ
from .http_client import HttpClient, UpstreamError, fold_text, haversine_km, rome_now

APAM_AUTOCOMPLETE_URL = "https://www.apam.it/it/autocomplete-stop"
APAM_INCOMING_TRIPS_URL = "https://www.apam.it/it/mappa/get-incoming-trips"
BIKEMI_STATION_INFO_URL = "https://gbfs.urbansharing.com/bikemi.com/station_information.json"
BIKEMI_STATION_STATUS_URL = "https://gbfs.urbansharing.com/bikemi.com/station_status.json"

MAX_STOP_UPDATES_PER_TRIP = 10

_VALID_BUSONE_DATA_TYPES = ("both", "trip_updates", "vehicle_positions")
_APAM_HEADERS = {"X-Requested-With": "XMLHttpRequest"}


def _get_field(mapping: Mapping[str, Any], *keys: str, default: Any = None) -> Any:
    for key in keys:
        if key in mapping and mapping[key] is not None:
            return mapping[key]
    return default


def _first_list_field(mapping: Mapping[str, Any], *keys: str) -> list[Any] | None:
    for key in keys:
        val = mapping.get(key)
        if isinstance(val, list):
            return val
    return None


def _extract_apam_trips(incoming_raw: Any) -> list[Mapping[str, Any]]:
    """Extract flat trip dicts from APAM responses (both route-group buckets and flat lists)."""
    candidates: list[Any]
    if isinstance(incoming_raw, list):
        candidates = incoming_raw
    elif isinstance(incoming_raw, Mapping):
        extracted = _first_list_field(incoming_raw, "trips", "results", "data", "incomingTrips")
        if extracted is not None:
            candidates = list(extracted)
        elif "results" in incoming_raw and incoming_raw["results"] is not None:
            raise UpstreamError(
                source="apam",
                message="Unexpected non-list 'results' field in APAM incoming trips response.",
            )
        else:
            candidates = []
    else:
        raise UpstreamError(
            source="apam",
            message="Unexpected APAM incoming trips response format.",
        )

    has_buckets = any(isinstance(item, Mapping) and isinstance(item.get("trips"), list) for item in candidates)
    if not has_buckets:
        return [item for item in candidates if isinstance(item, Mapping)]

    all_bucket = next(
        (
            item
            for item in candidates
            if isinstance(item, Mapping)
            and isinstance(item.get("trips"), list)
            and (clean_str(item.get("key")) or "").casefold() == "0000all"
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
        dedup_key = get_str_field(trip, "tripid", "tripId", "courseId")
        if dedup_key is not None:
            if dedup_key in seen_ids:
                continue
            seen_ids.add(dedup_key)
        deduped.append(trip)
    return deduped


def _format_apam_arrival(
    arrival_raw: Any,
    *,
    base_dt: datetime,
) -> tuple[str | None, str | None, str | None]:
    """Format APAM relative arrivalTime ({h, i, s}) into (wait_duration, countdown_str, estimated_arrival_time)."""
    if isinstance(arrival_raw, Mapping):
        if to_bool(arrival_raw.get("invert"), default=False):
            return None, None, None
        h_raw = to_int(arrival_raw.get("h"))
        m_raw = to_int(arrival_raw.get("i"))
        s_raw = to_int(arrival_raw.get("s"))
        if h_raw is None and m_raw is None and s_raw is None:
            return None, None, None
        hours = h_raw if h_raw is not None else 0
        minutes = m_raw if m_raw is not None else 0
        seconds = s_raw if s_raw is not None else 0
        if hours < 0 or minutes < 0 or seconds < 0:
            return None, None, None

        wait_duration = f"{hours:02d}:{minutes:02d}:{seconds:02d}"
        if hours > 0:
            countdown = f"{hours}h {minutes}m"
        elif minutes > 0:
            countdown = f"{minutes} min"
        elif seconds > 0:
            countdown = f"{seconds}s"
        else:
            countdown = "now"

        try:
            estimated_dt = base_dt + timedelta(hours=hours, minutes=minutes, seconds=seconds)
        except OverflowError:
            return None, None, None
        return wait_duration, countdown, estimated_dt.strftime("%H:%M")

    text = clean_str(arrival_raw)
    if text is None:
        return None, None, None
    return text, text, None


def _extract_bikemi_stations(payload: Any, *, feed_name: str) -> list[Any]:
    if not isinstance(payload, Mapping):
        raise UpstreamError(
            source="bikemi",
            message=f"Unexpected non-object payload from BikeMi {feed_name} feed.",
        )
    data = payload.get("data")
    if not isinstance(data, Mapping):
        raise UpstreamError(
            source="bikemi",
            message=f"Missing or invalid 'data' object in BikeMi {feed_name} feed.",
        )
    stations = data.get("stations")
    if not isinstance(stations, list):
        raise UpstreamError(
            source="bikemi",
            message=f"Missing or non-list 'data.stations' in BikeMi {feed_name} feed.",
        )
    return stations


def _parse_trip_updates(
    payload: Any,
    *,
    route_filter: str | None,
    stop_filter: str | None,
    trip_filter: str | None,
) -> tuple[list[dict[str, Any]], int | None]:
    if not isinstance(payload, Mapping):
        return [], None

    header = payload.get("header")
    feed_ts = to_int(header.get("timestamp")) if isinstance(header, Mapping) else None
    entities = _first_list_field(payload, "entity", "entities")
    if entities is None:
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

        trip_id_val = get_str_field(trip, "trip_id", "tripId")
        route_id_val = get_str_field(trip, "route_id", "routeId")

        if route_filter and route_filter not in (route_id_val or "").casefold():
            continue
        if trip_filter and (trip_id_val or "").casefold() != trip_filter:
            continue

        raw_stus = _first_list_field(tu, "stop_time_update", "stopTimeUpdate") or []
        projected_stus: list[dict[str, Any]] = []
        omitted_no_data_stops = 0
        for stu in raw_stus:
            if not isinstance(stu, Mapping):
                continue
            stu_stop_id = get_str_field(stu, "stop_id", "stopId")
            if stop_filter and (stu_stop_id or "").casefold() != stop_filter:
                continue
            arrival = stu.get("arrival") if isinstance(stu.get("arrival"), Mapping) else {}
            departure = stu.get("departure") if isinstance(stu.get("departure"), Mapping) else {}
            arrival_delay = to_int(arrival.get("delay"))
            arrival_time = to_int(arrival.get("time"))
            departure_delay = to_int(departure.get("delay"))
            departure_time = to_int(departure.get("time"))
            stu_sched = _get_field(stu, "schedule_relationship", "scheduleRelationship")

            is_no_data_enum = (isinstance(stu_sched, str) and stu_sched.strip().upper() == "NO_DATA") or (
                isinstance(stu_sched, int) and not isinstance(stu_sched, bool) and stu_sched == 2
            )
            is_empty_no_data = (
                is_no_data_enum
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
                "stop_sequence": to_int(_get_field(stu, "stop_sequence", "stopSequence")),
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

        delay = to_int(_get_field(tu, "delay"))
        if delay is None:
            for stu_item in projected_stus:
                if stu_item["arrival_delay"] is not None:
                    delay = stu_item["arrival_delay"]
                    break
                if stu_item["departure_delay"] is not None:
                    delay = stu_item["departure_delay"]
                    break

        if not stop_filter and not trip_filter and not projected_stus and delay is None:
            continue

        truncated_stop_updates = 0
        if len(projected_stus) > MAX_STOP_UPDATES_PER_TRIP:
            truncated_stop_updates = len(projected_stus) - MAX_STOP_UPDATES_PER_TRIP
            projected_stus = projected_stus[:MAX_STOP_UPDATES_PER_TRIP]

        item: dict[str, Any] = {
            "entity_id": clean_str(entity.get("id")),
            "trip_id": trip_id_val,
            "route_id": route_id_val,
            "direction_id": to_int(_get_field(trip, "direction_id", "directionId")),
            "start_time": get_str_field(trip, "start_time", "startTime"),
            "start_date": get_str_field(trip, "start_date", "startDate"),
            "vehicle_id": clean_str(vehicle.get("id")),
            "vehicle_label": clean_str(vehicle.get("label")),
            "delay": delay,
            "timestamp": to_int(tu.get("timestamp")),
            "stop_time_updates": projected_stus,
        }
        if omitted_no_data_stops > 0:
            item["omitted_no_data_stops"] = omitted_no_data_stops
        if truncated_stop_updates > 0:
            item["truncated_stop_updates"] = truncated_stop_updates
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
) -> tuple[list[dict[str, Any]], int | None]:
    if not isinstance(payload, Mapping):
        return [], None

    header = payload.get("header")
    feed_ts = to_int(header.get("timestamp")) if isinstance(header, Mapping) else None
    entities = _first_list_field(payload, "entity", "entities")
    if entities is None:
        return [], feed_ts

    matched_with_dist: list[tuple[float, dict[str, Any]]] = []
    for entity in entities:
        if not isinstance(entity, Mapping):
            continue
        vp = entity.get("vehicle")
        if not isinstance(vp, Mapping):
            continue

        trip = vp.get("trip") if isinstance(vp.get("trip"), Mapping) else {}
        vehicle = vp.get("vehicle") if isinstance(vp.get("vehicle"), Mapping) else {}
        position = vp.get("position") if isinstance(vp.get("position"), Mapping) else {}

        trip_id_val = get_str_field(trip, "trip_id", "tripId")
        route_id_val = get_str_field(trip, "route_id", "routeId")
        stop_id_val = get_str_field(vp, "stop_id", "stopId")

        if route_filter and route_filter not in (route_id_val or "").casefold():
            continue
        if trip_filter and (trip_id_val or "").casefold() != trip_filter:
            continue
        if stop_filter and (stop_id_val or "").casefold() != stop_filter:
            continue

        v_lat = to_float(position.get("latitude"))
        v_lon = to_float(position.get("longitude"))

        raw_dist: float | None = None
        if lat is not None and lon is not None:
            if v_lat is None or v_lon is None:
                continue
            raw_dist = haversine_km(lat, lon, v_lat, v_lon)
            if radius_km is not None and raw_dist > radius_km:
                continue

        item: dict[str, Any] = {
            "entity_id": clean_str(entity.get("id")),
            "trip_id": trip_id_val,
            "route_id": route_id_val,
            "direction_id": to_int(_get_field(trip, "direction_id", "directionId")),
            "vehicle_id": clean_str(vehicle.get("id")),
            "vehicle_label": clean_str(vehicle.get("label")),
            "license_plate": get_str_field(vehicle, "license_plate", "licensePlate"),
            "lat": v_lat,
            "lon": v_lon,
            "bearing": to_float(position.get("bearing")),
            "speed": to_float(position.get("speed")),
            "stop_id": stop_id_val,
            "current_stop_sequence": to_int(_get_field(vp, "current_stop_sequence", "currentStopSequence")),
            "current_status": _get_field(vp, "current_status", "currentStatus"),
            "occupancy_status": _get_field(vp, "occupancy_status", "occupancyStatus"),
            "timestamp": to_int(vp.get("timestamp")),
        }
        if raw_dist is not None:
            item["distance_km"] = round(raw_dist, 3)
        matched_with_dist.append((raw_dist if raw_dist is not None else 0.0, item))

    if lat is not None and lon is not None:
        matched_with_dist.sort(key=lambda pair: pair[0])

    return [item for _, item in matched_with_dist], feed_ts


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
        slug = operator.strip().lower() if isinstance(operator, str) else ""
        spec = BUSONE_RT_FEEDS.get(slug)
        if spec is None:
            valid_ops = ", ".join(BUSONE_RT_FEEDS.keys())
            raise ValueError(f"Unknown BusOne Lombardia bus operator: {operator!r}. Valid operators: {valid_ops}.")

        dtype = data_type.strip().lower() if isinstance(data_type, str) else ""
        if dtype not in _VALID_BUSONE_DATA_TYPES:
            raise ValueError(f"Invalid data_type: {data_type!r}. Valid values: {', '.join(_VALID_BUSONE_DATA_TYPES)}.")

        coords = validate_coords(lat, lon)
        valid_radius = validate_radius_km(radius_km)
        if valid_radius is not None and coords is None:
            raise ValueError("radius_km requires both lat and lon to be provided.")

        effective_limit = clamp_limit(limit, default=25, max_limit=100)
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
                tu_msg = tu_res.message if isinstance(tu_res, UpstreamError) else str(tu_res)
                vp_msg = vp_res.message if isinstance(vp_res, UpstreamError) else str(vp_res)
                status_code = (
                    tu_res.status_code
                    if isinstance(tu_res, UpstreamError) and tu_res.status_code is not None
                    else (vp_res.status_code if isinstance(vp_res, UpstreamError) else None)
                )
                hint = (
                    tu_res.hint
                    if isinstance(tu_res, UpstreamError) and tu_res.hint
                    else (vp_res.hint if isinstance(vp_res, UpstreamError) else None)
                )
                raise UpstreamError(
                    source=f"busone:{slug}",
                    message=(
                        f"Failed fetching both BusOne feeds: trip_updates=({tu_msg}); vehicle_positions=({vp_msg})"
                    ),
                    status_code=status_code,
                    hint=hint,
                )
            if isinstance(tu_res, Exception):
                errors.append(format_error_dict(tu_res, default_source=f"busone:{slug}:trip_updates"))
            else:
                tu_payload = tu_res
            if isinstance(vp_res, Exception):
                errors.append(format_error_dict(vp_res, default_source=f"busone:{slug}:vehicle_positions"))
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
        if coords is not None and dtype == "both":
            result["note"] = "Proximity filter (lat/lon/radius_km) applies to vehicle_positions only."

        total_matched: dict[str, int] = {}
        feed_timestamps: dict[str, int] = {}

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
                lat=coords[0] if coords is not None else None,
                lon=coords[1] if coords is not None else None,
                radius_km=valid_radius,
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
        stop_clean = stop.strip() if isinstance(stop, str) else ""
        if not stop_clean:
            raise ValueError("Stop name or code must not be empty.")

        effective_limit = clamp_limit(limit, default=20, max_limit=100)
        now = rome_now()
        parsed_date = parse_date_rome(date)
        parsed_time = parse_time_hms(time)
        resolved_date = parsed_date if parsed_date is not None else now.date()
        hour, minute, second = parsed_time if parsed_time is not None else (now.hour, now.minute, now.second)
        base_dt = datetime(
            resolved_date.year,
            resolved_date.month,
            resolved_date.day,
            hour,
            minute,
            second,
            tzinfo=now.tzinfo or ROME_TZ,
        )
        date_str = resolved_date.strftime("%d/%m/%Y")
        time_str = f"{hour:02d}:{minute:02d}"

        autocomplete_raw = await self.http.get_json(
            APAM_AUTOCOMPLETE_URL,
            source="apam:autocomplete",
            params={"string": stop_clean, "fastSearch": "true"},
            headers=_APAM_HEADERS,
            cache_ttl=300.0,
        )

        raw_candidates: list[Any]
        if isinstance(autocomplete_raw, Mapping):
            results_field = autocomplete_raw.get("results")
            if results_field is None:
                raw_candidates = []
            elif isinstance(results_field, list):
                raw_candidates = results_field
            else:
                raise UpstreamError(
                    source="apam",
                    message="Unexpected non-list 'results' field in APAM autocomplete response.",
                )
        elif isinstance(autocomplete_raw, list):
            raw_candidates = autocomplete_raw
        else:
            raise UpstreamError(
                source="apam",
                message="Unexpected APAM autocomplete response format.",
            )

        candidates: list[dict[str, Any]] = []
        seen_codes: set[str] = set()
        for entry in raw_candidates:
            if not isinstance(entry, Mapping):
                continue
            code = get_str_field(entry, "code", "id")
            if not code:
                continue
            code_key = code.casefold()
            if code_key in seen_codes:
                continue
            seen_codes.add(code_key)
            name = get_str_field(entry, "name", "text", "description") or code
            lon_val = to_float(entry.get("lng"), unwrap_list=True)
            if lon_val is None:
                lon_val = to_float(entry.get("lon"), unwrap_list=True)
            candidates.append(
                {
                    "code": code,
                    "name": name,
                    "description": clean_str(entry.get("description")),
                    "lat": to_float(entry.get("lat"), unwrap_list=True),
                    "lon": lon_val,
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
                "lon": None,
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
            wait_duration, countdown_str, estimated_arrival_time = _format_apam_arrival(
                _get_field(trip, "arrivalTime", "arrival_time"),
                base_dt=base_dt,
            )
            trip_item: dict[str, Any] = {
                "route": get_str_field(trip, "routeShortName", "routeId", "route"),
                "route_name": get_str_field(trip, "routeLongName", "routeDescription"),
                "wait_duration": wait_duration,
                "countdown_str": countdown_str,
                "estimated_arrival_time": estimated_arrival_time,
                "trip_id": get_str_field(trip, "tripid", "tripId", "courseId"),
            }
            direction = get_str_field(trip, "direction", "tripHeadsign", "headsign")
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
        coords = validate_coords(lat, lon)
        validated_radius = validate_radius_km(radius_km)
        if validated_radius is None:
            raise ValueError("radius_km must not be None.")

        effective_limit = clamp_limit(limit, default=15, max_limit=100)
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

        info_stations = _extract_bikemi_stations(info_payload, feed_name="station_information")
        status_stations = _extract_bikemi_stations(status_payload, feed_name="station_status")

        status_by_id: dict[str, Mapping[str, Any]] = {}
        for st in status_stations:
            if isinstance(st, Mapping):
                sid = clean_str(st.get("station_id"))
                if sid is not None:
                    status_by_id[sid] = st

        has_query = bool(query and query.strip())
        folded_query = fold_text(query) if has_query and query is not None else None
        if has_query and not folded_query:
            return {
                "source": "bikemi",
                "last_updated": to_int(status_payload.get("last_updated")),
                "total_matched": 0,
                "stations": [],
            }

        matched_with_dist: list[tuple[float, dict[str, Any]]] = []
        for info in info_stations:
            if not isinstance(info, Mapping):
                continue
            sid = clean_str(info.get("station_id"))
            if sid is None:
                continue
            name = clean_str(info.get("name")) or sid
            address = clean_str(info.get("address")) or ""
            s_lat = to_float(info.get("lat"))
            s_lon = to_float(info.get("lon"))

            if folded_query:
                haystack = f"{fold_text(name)} {fold_text(address)}"
                if folded_query not in haystack and sid.casefold() != folded_query:
                    continue

            raw_dist: float | None = None
            if coords is not None:
                if s_lat is None or s_lon is None:
                    continue
                raw_dist = haversine_km(coords[0], coords[1], s_lat, s_lon)
                if raw_dist > validated_radius:
                    continue

            st = status_by_id.get(sid)
            status_available = st is not None
            if st is not None:
                bikes_available = to_int(st.get("num_bikes_available"))
                docks_available = to_int(st.get("num_docks_available"))
                is_renting: bool | None = to_bool(st.get("is_renting"), default=False)
                is_returning: bool | None = to_bool(st.get("is_returning"), default=False)
                vehicle_types = st.get("vehicle_types_available")
            else:
                bikes_available = None
                docks_available = None
                is_renting = None
                is_returning = None
                vehicle_types = None

            item: dict[str, Any] = {
                "station_id": sid,
                "name": name,
                "address": address,
                "lat": s_lat,
                "lon": s_lon,
                "status_available": status_available,
                "bikes_available": bikes_available,
                "docks_available": docks_available,
                "is_renting": is_renting,
                "is_returning": is_returning,
            }
            if raw_dist is not None:
                item["distance_km"] = round(raw_dist, 3)
            if isinstance(vehicle_types, list) and vehicle_types:
                item["vehicle_types_available"] = vehicle_types
            matched_with_dist.append((raw_dist if raw_dist is not None else 0.0, item))

        if coords is not None:
            matched_with_dist.sort(key=lambda pair: pair[0])
            matched = [item for _, item in matched_with_dist]
        else:
            matched = [item for _, item in matched_with_dist]
            matched.sort(key=lambda row: fold_text(row["name"]))

        return {
            "source": "bikemi",
            "last_updated": to_int(status_payload.get("last_updated")),
            "total_matched": len(matched),
            "stations": matched[:effective_limit],
        }


__all__ = [
    "APAM_AUTOCOMPLETE_URL",
    "APAM_INCOMING_TRIPS_URL",
    "BIKEMI_STATION_INFO_URL",
    "BIKEMI_STATION_STATUS_URL",
    "MAX_STOP_UPDATES_PER_TRIP",
    "RealtimeBusesClient",
]
