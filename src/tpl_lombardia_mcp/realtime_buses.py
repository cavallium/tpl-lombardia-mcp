"""Real-time bus & micromobility clients: BusOne Lombardia GTFS-RT, APAM Mantova, and BikeMi GBFS."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

from ._utils import (
    clamp_limit,
    clean_str,
    format_error_dict,
    gather_catching_exceptions,
    get_str_field,
    parse_rome_datetime,
    sanitize_coords,
    to_bool,
    to_float,
    to_int,
    validate_coords,
    validate_radius_km,
)
from .config import BUSONE_RT_FEEDS, ROME_TZ, BusOneRtFeedSpec
from .http_client import HttpClient, UpstreamError, fold_text, haversine_km, rome_now

APAM_AUTOCOMPLETE_URL = "https://www.apam.it/it/autocomplete-stop"
APAM_INCOMING_TRIPS_URL = "https://www.apam.it/it/mappa/get-incoming-trips"
BIKEMI_STATION_INFO_URL = "https://gbfs.urbansharing.com/bikemi.com/station_information.json"
BIKEMI_STATION_STATUS_URL = "https://gbfs.urbansharing.com/bikemi.com/station_status.json"

MAX_STOP_UPDATES_PER_TRIP = 10
MAX_STOP_UPDATES_SINGLE_TRIP = 200

_VALID_BUSONE_DATA_TYPES = ("both", "trip_updates", "vehicle_positions")
_APAM_HEADERS = {"X-Requested-With": "XMLHttpRequest"}


def _normalize_optional_filter(value: Any, name: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"{name} must be a string or None, got {value!r}.")
    cleaned = value.strip()
    return cleaned.casefold() if cleaned else None


def _get_field(mapping: Mapping[str, Any], *keys: str, default: Any = None) -> Any:
    for key in keys:
        if key in mapping and mapping[key] is not None:
            return mapping[key]
    return default


def _get_int_field(mapping: Mapping[str, Any], *keys: str) -> int | None:
    """Return the first parseable integer among ``keys``, skipping empty strings, booleans, and containers."""
    for key in keys:
        if key in mapping:
            parsed = to_int(mapping[key])
            if parsed is not None:
                return parsed
    return None


def _get_scalar_enum_field(mapping: Mapping[str, Any], *keys: str) -> str | int | None:
    """Return the first non-empty string or integer enum value among ``keys``, skipping booleans and containers."""
    for key in keys:
        if key not in mapping:
            continue
        val = mapping[key]
        if val is None or isinstance(val, bool):
            continue
        if isinstance(val, int):
            return val
        if isinstance(val, str):
            cleaned = val.strip()
            if cleaned:
                return cleaned
    return None


def _first_list_field(mapping: Mapping[str, Any], *keys: str) -> list[Any] | None:
    for key in keys:
        val = mapping.get(key)
        if isinstance(val, list):
            return val
    return None


def _is_non_default_trip_schedule_relationship(sched_rel: Any) -> bool:
    """Return True when a GTFS-RT TripDescriptor schedule_relationship is present and non-SCHEDULED."""
    if sched_rel is None or isinstance(sched_rel, bool):
        return False
    if isinstance(sched_rel, str):
        norm = sched_rel.strip().upper()
        return bool(norm) and norm not in ("SCHEDULED", "0")
    if isinstance(sched_rel, int):
        return sched_rel != 0
    return False


def _validate_busone_payload(payload: Any, *, source: str) -> Mapping[str, Any]:
    """Validate top-level BusOne GTFS-RT JSON structure before parsing."""
    if not isinstance(payload, Mapping):
        raise UpstreamError(
            source=source,
            message=f"Unexpected non-object JSON payload from BusOne feed ({source}).",
        )
    for key in ("entity", "entities"):
        if key in payload:
            val = payload[key]
            if val is not None and not isinstance(val, list):
                raise UpstreamError(
                    source=source,
                    message=f"Unexpected non-list '{key}' field in BusOne feed ({source}).",
                )
    return payload


def _parse_apam_wait_seconds(arrival_raw: Any) -> int | None:
    """Parse an APAM PHP DateInterval mapping ({d, h, i, s, invert}) into non-negative total seconds."""
    if not isinstance(arrival_raw, Mapping):
        return None
    if to_bool(arrival_raw.get("invert"), default=False):
        return None
    d_raw = to_int(arrival_raw.get("d"))
    h_raw = to_int(arrival_raw.get("h"))
    m_raw = to_int(arrival_raw.get("i"))
    s_raw = to_int(arrival_raw.get("s"))
    if d_raw is None and h_raw is None and m_raw is None and s_raw is None:
        return None
    days = d_raw if d_raw is not None else 0
    hours = h_raw if h_raw is not None else 0
    minutes = m_raw if m_raw is not None else 0
    seconds = s_raw if s_raw is not None else 0
    if days < 0 or hours < 0 or minutes < 0 or seconds < 0:
        return None
    return days * 86400 + hours * 3600 + minutes * 60 + seconds


def _sanitize_bikemi_vehicle_types(raw: Any) -> list[dict[str, Any]]:
    """Copy and normalize GBFS vehicle_types_available entries into fresh dicts."""
    if not isinstance(raw, list):
        return []
    normalized: list[dict[str, Any]] = []
    for entry in raw:
        if not isinstance(entry, Mapping):
            continue
        vt_id = clean_str(entry.get("vehicle_type_id"))
        count = to_int(entry.get("count"))
        if vt_id is None and count is None:
            continue
        normalized.append(
            {
                "vehicle_type_id": vt_id,
                "count": count,
            }
        )
    return normalized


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

    if all_bucket is None:
        deduped.sort(
            key=lambda trip: (
                (secs := _parse_apam_wait_seconds(_get_field(trip, "arrivalTime", "arrival_time"))) is None,
                secs if secs is not None else 0,
            )
        )
    return deduped


def _format_apam_arrival(
    arrival_raw: Any,
    *,
    base_dt: datetime,
) -> tuple[str | None, str | None, str | None, str | None]:
    """Format APAM relative arrivalTime ({d, h, i, s}) into (wait_duration, countdown, HH:MM, ISO datetime)."""
    if isinstance(arrival_raw, Mapping):
        total_seconds = _parse_apam_wait_seconds(arrival_raw)
        if total_seconds is None:
            return None, None, None, None

        hours, rem = divmod(total_seconds, 3600)
        minutes, seconds = divmod(rem, 60)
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
            estimated_dt = (base_dt.astimezone(UTC) + timedelta(seconds=total_seconds)).astimezone(ROME_TZ)
        except (OverflowError, OSError, ValueError):
            return None, None, None, None
        return (
            wait_duration,
            countdown,
            estimated_dt.strftime("%H:%M"),
            estimated_dt.isoformat(timespec="minutes"),
        )

    text = clean_str(arrival_raw)
    if text is None:
        return None, None, None, None
    return text, text, None, None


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


def _parse_stop_time_updates(
    tu: Mapping[str, Any],
    *,
    stop_filter: str | None,
) -> tuple[list[dict[str, Any]], int]:
    raw_stus = _first_list_field(tu, "stop_time_update", "stopTimeUpdate") or []
    projected_stus: list[dict[str, Any]] = []
    omitted_no_data_stops = 0
    for stu in raw_stus:
        if not isinstance(stu, Mapping):
            continue
        stu_stop_id = get_str_field(stu, "stop_id", "stopId")
        if stop_filter and (stu_stop_id or "").casefold() != stop_filter:
            continue
        raw_arrival = stu.get("arrival")
        arrival: Mapping[str, Any] = raw_arrival if isinstance(raw_arrival, Mapping) else {}
        raw_departure = stu.get("departure")
        departure: Mapping[str, Any] = raw_departure if isinstance(raw_departure, Mapping) else {}
        arrival_delay = to_int(arrival.get("delay"))
        arrival_time = to_int(arrival.get("time"))
        departure_delay = to_int(departure.get("delay"))
        departure_time = to_int(departure.get("time"))
        stu_sched = _get_scalar_enum_field(stu, "schedule_relationship", "scheduleRelationship")

        is_no_data_enum = (isinstance(stu_sched, str) and stu_sched.upper() == "NO_DATA") or stu_sched == 2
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
            "stop_sequence": _get_int_field(stu, "stop_sequence", "stopSequence"),
            "arrival_delay": arrival_delay,
            "arrival_time": arrival_time,
            "departure_delay": departure_delay,
            "departure_time": departure_time,
        }
        if stu_sched is not None:
            stu_item["schedule_relationship"] = stu_sched
        projected_stus.append(stu_item)
    return projected_stus, omitted_no_data_stops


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

    max_stops = MAX_STOP_UPDATES_SINGLE_TRIP if trip_filter else MAX_STOP_UPDATES_PER_TRIP
    matched: list[dict[str, Any]] = []
    for entity in entities:
        if not isinstance(entity, Mapping):
            continue
        tu = _get_field(entity, "trip_update", "tripUpdate")
        if not isinstance(tu, Mapping):
            continue

        raw_trip = tu.get("trip")
        trip: Mapping[str, Any] = raw_trip if isinstance(raw_trip, Mapping) else {}
        raw_vehicle = tu.get("vehicle")
        vehicle: Mapping[str, Any] = raw_vehicle if isinstance(raw_vehicle, Mapping) else {}

        trip_id_val = get_str_field(trip, "trip_id", "tripId")
        route_id_val = get_str_field(trip, "route_id", "routeId")

        if route_filter and route_filter not in (route_id_val or "").casefold():
            continue
        if trip_filter and (trip_id_val or "").casefold() != trip_filter:
            continue

        projected_stus, omitted_no_data_stops = _parse_stop_time_updates(tu, stop_filter=stop_filter)
        if stop_filter and not projected_stus:
            continue

        delay = to_int(tu.get("delay"))
        if delay is None:
            for stu_item in projected_stus:
                if stu_item["arrival_delay"] is not None:
                    delay = stu_item["arrival_delay"]
                    break
                if stu_item["departure_delay"] is not None:
                    delay = stu_item["departure_delay"]
                    break

        sched_rel = _get_scalar_enum_field(trip, "schedule_relationship", "scheduleRelationship")
        has_non_default_sched = _is_non_default_trip_schedule_relationship(sched_rel)
        if not stop_filter and not trip_filter and not projected_stus and delay is None and not has_non_default_sched:
            continue

        truncated_stop_updates = 0
        if len(projected_stus) > max_stops:
            truncated_stop_updates = len(projected_stus) - max_stops
            projected_stus = projected_stus[:max_stops]

        item: dict[str, Any] = {
            "entity_id": clean_str(entity.get("id")),
            "trip_id": trip_id_val,
            "route_id": route_id_val,
            "direction_id": _get_int_field(trip, "direction_id", "directionId"),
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

        raw_trip = vp.get("trip")
        trip: Mapping[str, Any] = raw_trip if isinstance(raw_trip, Mapping) else {}
        raw_vehicle = vp.get("vehicle")
        vehicle: Mapping[str, Any] = raw_vehicle if isinstance(raw_vehicle, Mapping) else {}
        raw_position = vp.get("position")
        position: Mapping[str, Any] = raw_position if isinstance(raw_position, Mapping) else {}

        trip_id_val = get_str_field(trip, "trip_id", "tripId")
        route_id_val = get_str_field(trip, "route_id", "routeId")
        stop_id_val = get_str_field(vp, "stop_id", "stopId")

        if route_filter and route_filter not in (route_id_val or "").casefold():
            continue
        if trip_filter and (trip_id_val or "").casefold() != trip_filter:
            continue
        if stop_filter and (stop_id_val or "").casefold() != stop_filter:
            continue

        v_lat, v_lon = sanitize_coords(position.get("latitude"), position.get("longitude"))

        raw_dist: float | None = None
        if lat is not None and lon is not None:
            if v_lat is None or v_lon is None:
                continue
            raw_dist = haversine_km(lat, lon, v_lat, v_lon)
            if radius_km is not None and raw_dist > radius_km:
                continue

        raw_bearing = to_float(position.get("bearing"))
        bearing = raw_bearing if raw_bearing is not None and 0.0 <= raw_bearing <= 360.0 else None
        raw_speed = to_float(position.get("speed"))
        speed = raw_speed if raw_speed is not None and raw_speed >= 0.0 else None

        item: dict[str, Any] = {
            "entity_id": clean_str(entity.get("id")),
            "trip_id": trip_id_val,
            "route_id": route_id_val,
            "direction_id": _get_int_field(trip, "direction_id", "directionId"),
            "vehicle_id": clean_str(vehicle.get("id")),
            "vehicle_label": clean_str(vehicle.get("label")),
            "license_plate": get_str_field(vehicle, "license_plate", "licensePlate"),
            "lat": v_lat,
            "lon": v_lon,
            "bearing": bearing,
            "speed": speed,
            "stop_id": stop_id_val,
            "current_stop_sequence": _get_int_field(vp, "current_stop_sequence", "currentStopSequence"),
            "current_status": _get_scalar_enum_field(vp, "current_status", "currentStatus"),
            "occupancy_status": _get_scalar_enum_field(vp, "occupancy_status", "occupancyStatus"),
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

    async def _fetch_busone_feeds(
        self,
        spec: BusOneRtFeedSpec,
        *,
        want_tu: bool,
        want_vp: bool,
        headers: dict[str, str],
    ) -> tuple[Mapping[str, Any] | None, Mapping[str, Any] | None, list[dict[str, Any]]]:
        tu_payload: Mapping[str, Any] | None = None
        vp_payload: Mapping[str, Any] | None = None
        errors: list[dict[str, Any]] = []
        tu_source = f"busone:{spec.slug}:trip_updates"
        vp_source = f"busone:{spec.slug}:vehicle_positions"

        if want_tu and want_vp:
            tu_res, vp_res = await gather_catching_exceptions(
                self.http.get_json(
                    spec.trip_updates_url,
                    source=tu_source,
                    headers=headers,
                    cache_ttl=20.0,
                ),
                self.http.get_json(
                    spec.vehicle_positions_url,
                    source=vp_source,
                    headers=headers,
                    cache_ttl=20.0,
                ),
            )

            tu_err: Exception | None = None
            vp_err: Exception | None = None
            if isinstance(tu_res, Exception):
                tu_err = tu_res
            else:
                try:
                    tu_payload = _validate_busone_payload(tu_res, source=tu_source)
                except UpstreamError as exc:
                    tu_err = exc

            if isinstance(vp_res, Exception):
                vp_err = vp_res
            else:
                try:
                    vp_payload = _validate_busone_payload(vp_res, source=vp_source)
                except UpstreamError as exc:
                    vp_err = exc

            if tu_err is not None and vp_err is not None:
                tu_msg = tu_err.message if isinstance(tu_err, UpstreamError) else str(tu_err)
                vp_msg = vp_err.message if isinstance(vp_err, UpstreamError) else str(vp_err)
                status_code = (
                    tu_err.status_code
                    if isinstance(tu_err, UpstreamError) and tu_err.status_code is not None
                    else (vp_err.status_code if isinstance(vp_err, UpstreamError) else None)
                )
                hint = (
                    tu_err.hint
                    if isinstance(tu_err, UpstreamError) and tu_err.hint
                    else (vp_err.hint if isinstance(vp_err, UpstreamError) else None)
                )
                raise UpstreamError(
                    source=f"busone:{spec.slug}",
                    message=(
                        f"Failed fetching both BusOne feeds: trip_updates=({tu_msg}); vehicle_positions=({vp_msg})"
                    ),
                    status_code=status_code,
                    hint=hint,
                )
            if tu_err is not None:
                errors.append(format_error_dict(tu_err, default_source=tu_source))
            if vp_err is not None:
                errors.append(format_error_dict(vp_err, default_source=vp_source))
        elif want_tu:
            raw_tu = await self.http.get_json(
                spec.trip_updates_url,
                source=tu_source,
                headers=headers,
                cache_ttl=20.0,
            )
            tu_payload = _validate_busone_payload(raw_tu, source=tu_source)
        else:
            raw_vp = await self.http.get_json(
                spec.vehicle_positions_url,
                source=vp_source,
                headers=headers,
                cache_ttl=20.0,
            )
            vp_payload = _validate_busone_payload(raw_vp, source=vp_source)

        return tu_payload, vp_payload, errors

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

        route_filter = _normalize_optional_filter(route_id, "route_id")
        stop_filter = _normalize_optional_filter(stop_id, "stop_id")
        trip_filter = _normalize_optional_filter(trip_id, "trip_id")

        coords = validate_coords(lat, lon)
        valid_radius = validate_radius_km(radius_km)
        if valid_radius is not None and coords is None:
            raise ValueError("radius_km requires both lat and lon to be provided.")
        if coords is not None and dtype == "trip_updates":
            raise ValueError(
                "lat/lon/radius_km proximity filtering applies only when data_type is 'vehicle_positions' or 'both'."
            )

        effective_limit = clamp_limit(limit, default=25, max_limit=100)
        headers = self.http.busone_headers()

        want_tu = dtype in ("both", "trip_updates")
        want_vp = dtype in ("both", "vehicle_positions")

        tu_payload, vp_payload, errors = await self._fetch_busone_feeds(
            spec,
            want_tu=want_tu,
            want_vp=want_vp,
            headers=headers,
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

    async def _resolve_apam_stop(self, stop_clean: str) -> tuple[dict[str, Any], list[dict[str, Any]]]:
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
            raw_lon = entry.get("lng")
            if to_float(raw_lon, unwrap_list=True) is None:
                raw_lon = entry.get("lon")
            s_lat, s_lon = sanitize_coords(entry.get("lat"), raw_lon, unwrap_list=True)
            candidates.append(
                {
                    "code": code,
                    "name": name,
                    "description": clean_str(entry.get("description")),
                    "lat": s_lat,
                    "lon": s_lon,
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
        return selected, candidates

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
        base_dt = parse_rome_datetime(
            date,
            time,
            now=rome_now().replace(second=0, microsecond=0),
        ).replace(second=0, microsecond=0)
        date_str = base_dt.strftime("%d/%m/%Y")
        time_str = base_dt.strftime("%H:%M")

        selected, candidates = await self._resolve_apam_stop(stop_clean)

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
            wait_duration, countdown_str, estimated_arrival_time, estimated_arrival_datetime = _format_apam_arrival(
                _get_field(trip, "arrivalTime", "arrival_time"),
                base_dt=base_dt,
            )
            trip_item: dict[str, Any] = {
                "route": get_str_field(trip, "routeShortName", "routeId", "route"),
                "route_name": get_str_field(trip, "routeLongName", "routeDescription"),
                "wait_duration": wait_duration,
                "countdown_str": countdown_str,
                "estimated_arrival_time": estimated_arrival_time,
                "estimated_arrival_datetime": estimated_arrival_datetime,
                "trip_id": get_str_field(trip, "tripid", "tripId", "courseId"),
            }
            direction = get_str_field(trip, "direction", "tripHeadsign", "headsign")
            if direction is not None:
                trip_item["direction"] = direction
            projected_trips.append(trip_item)

        incoming_trips = projected_trips[:effective_limit]
        result: dict[str, Any] = {
            "source": "apam",
            "stop": selected,
            "date": date_str,
            "time": time_str,
            "count": len(incoming_trips),
            "total_matched": len(projected_trips),
            "incoming_trips": incoming_trips,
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
        radius_km: float | None = None,
        limit: int = 15,
    ) -> dict[str, Any]:
        """Join BikeMi Milano GBFS station_information and station_status with query/proximity filters."""
        if query is not None and not isinstance(query, str):
            raise ValueError(f"query must be a string or None, got {query!r}.")
        coords = validate_coords(lat, lon)
        valid_radius = validate_radius_km(radius_km, allow_zero=False)
        if valid_radius is not None and coords is None:
            raise ValueError("radius_km requires both lat and lon to be provided.")
        effective_radius_km = valid_radius if valid_radius is not None else 1.0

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
                "count": 0,
                "total_matched": 0,
                "stations": [],
            }

        matched_with_dist: list[tuple[float, dict[str, Any]]] = []
        seen_station_ids: set[str] = set()
        for info in info_stations:
            if not isinstance(info, Mapping):
                continue
            sid = clean_str(info.get("station_id"))
            if sid is None or sid in seen_station_ids:
                continue
            seen_station_ids.add(sid)
            name = clean_str(info.get("name")) or sid
            address = clean_str(info.get("address")) or ""
            s_lat, s_lon = sanitize_coords(info.get("lat"), info.get("lon"))

            if folded_query:
                haystack = f"{fold_text(name)} {fold_text(address)}"
                if folded_query not in haystack and sid.casefold() != folded_query:
                    continue

            raw_dist: float | None = None
            if coords is not None:
                if s_lat is None or s_lon is None:
                    continue
                raw_dist = haversine_km(coords[0], coords[1], s_lat, s_lon)
                if raw_dist > effective_radius_km:
                    continue

            st = status_by_id.get(sid)
            status_available = st is not None
            if st is not None:
                bikes_available = to_int(st.get("num_bikes_available"))
                docks_available = to_int(st.get("num_docks_available"))
                is_renting: bool | None = to_bool(st.get("is_renting"), default=False)
                is_returning: bool | None = to_bool(st.get("is_returning"), default=False)
                vehicle_types = _sanitize_bikemi_vehicle_types(st.get("vehicle_types_available"))
            else:
                bikes_available = None
                docks_available = None
                is_renting = None
                is_returning = None
                vehicle_types = []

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
            if vehicle_types:
                item["vehicle_types_available"] = vehicle_types
            matched_with_dist.append((raw_dist if raw_dist is not None else 0.0, item))

        if coords is not None:
            matched_with_dist.sort(key=lambda pair: pair[0])
            matched = [item for _, item in matched_with_dist]
        else:
            matched = [item for _, item in matched_with_dist]
            matched.sort(key=lambda row: fold_text(row["name"]))

        stations = matched[:effective_limit]
        return {
            "source": "bikemi",
            "last_updated": to_int(status_payload.get("last_updated")),
            "count": len(stations),
            "total_matched": len(matched),
            "stations": stations,
        }


__all__ = [
    "APAM_AUTOCOMPLETE_URL",
    "APAM_INCOMING_TRIPS_URL",
    "BIKEMI_STATION_INFO_URL",
    "BIKEMI_STATION_STATUS_URL",
    "MAX_STOP_UPDATES_PER_TRIP",
    "MAX_STOP_UPDATES_SINGLE_TRIP",
    "RealtimeBusesClient",
]
