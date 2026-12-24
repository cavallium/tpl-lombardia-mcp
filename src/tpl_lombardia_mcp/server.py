"""MCP server entrypoint and 15 tool registrations for tpl-lombardia-mcp."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Annotated, Any, Literal

from mcp.server.mcpserver import Context, MCPServer
from mcp.types import ToolAnnotations
from pydantic import Field

from . import __version__
from ._utils import format_error_dict, parse_rome_datetime
from .alerts import AlertsClient
from .config import BUSONE_RT_FEEDS, GTFS_FEEDS, Config, get_operator_coverage
from .gtfs import GtfsEngine
from .http_client import HttpClient, UpstreamError
from .muoversi import MuoversiClient
from .rail import RailClient
from .realtime_buses import RealtimeBusesClient

SERVER_INSTRUCTIONS = (
    "Public transport MCP server for Lombardia, Milano, and Italian regional/national rail. "
    "Use Muoversi tools for all-Lombardia intermodal routing and stop timetables, rail tools for "
    "live ViaggiaTreno boards/tracking, Trenord direttrici and LeFrecce fares, bus/BikeMi/APAM "
    "tools for live urban/provincial transit, alerts for unified service notices and ATM Metro "
    "M1-M5 live status, and GTFS tools for exact static calendar/ephemeris queries."
)

GtfsFeedId = Literal[
    "atm",
    "trenord",
    "varesine",
    "arriva",
    "italo",
    "brescia",
    "autoguidovie",
    "starmobility",
    "asf",
    "trenitalia",
]

BusOneOperator = Literal["arriva", "brescia", "autoguidovie", "starmobility", "asf"]

AlertSourceLiteral = Literal[
    "atm",
    "trenord",
    "autoguidovie",
    "navigazione_laghi",
    "muoversi",
]

_READ_ONLY_ANNOTATIONS = ToolAnnotations(
    read_only_hint=True,
    destructive_hint=False,
    idempotent_hint=True,
    open_world_hint=True,
)


@dataclass
class AppContext:
    """Shared lifespan state holding configuration, HTTP client, and domain clients."""

    config: Config
    http: HttpClient
    rail: RailClient
    muoversi: MuoversiClient
    gtfs: GtfsEngine
    realtime_buses: RealtimeBusesClient
    alerts: AlertsClient


def _parse_rome_datetime(date_str: str | None, time_str: str | None) -> datetime | None:
    """Parse optional date (YYYY-MM-DD or DD/MM/YYYY) and time (HH:MM[:SS]) in Europe/Rome."""
    date_blank = date_str is None or (isinstance(date_str, str) and not date_str.strip())
    time_blank = time_str is None or (isinstance(time_str, str) and not time_str.strip())
    if date_blank and time_blank:
        return None
    return parse_rome_datetime(date_str, time_str)


def _get_app_context(ctx: Context[AppContext, Any]) -> AppContext:
    app_ctx = ctx.request_context.lifespan_context
    if not isinstance(app_ctx, AppContext):
        raise RuntimeError("Application context is not initialized.")
    return app_ctx


async def _run_tool(fn: Callable[[], Awaitable[dict[str, Any]]]) -> dict[str, Any]:
    """Execute a tool coroutine, converting UpstreamError and ValueError into structured payloads."""
    try:
        return await fn()
    except (UpstreamError, ValueError) as exc:
        return {"error": format_error_dict(exc, default_source="input")}


def _format_busone_note(enabled: bool) -> str:
    """Describe runtime BusOne proxy status and commercial-use caveats."""
    if enabled:
        return (
            "BusOne proxy is enabled with X-BusOne-Use: personal hardcoded (no commercial header mode). "
            "Setting TPL_LOMBARDIA_ENABLE_BUSONE=0 globally disables ALL BusOne-proxied feeds "
            "(including 'arriva' and 'italo', even though upstream BusOne permits commercial use for "
            "those two with attribution)."
        )
    return (
        "BusOne proxy is disabled (TPL_LOMBARDIA_ENABLE_BUSONE=0), globally disabling ALL "
        "BusOne-proxied feeds (including 'arriva' and 'italo', even though upstream BusOne permits "
        "commercial use for those two with attribution; this server hardcodes X-BusOne-Use: personal "
        "with no commercial header mode). Only official feeds and native public APIs are active."
    )


def _build_app_context(cfg: Config, http: HttpClient) -> AppContext:
    rail = RailClient(http)
    muoversi = MuoversiClient(http)
    gtfs = GtfsEngine(http)
    realtime_buses = RealtimeBusesClient(http)
    alerts = AlertsClient(
        http,
        get_trenord_alerts=rail.get_trenord_direttrici,
        get_muoversi_notices=muoversi.get_notices,
    )
    return AppContext(
        config=cfg,
        http=http,
        rail=rail,
        muoversi=muoversi,
        gtfs=gtfs,
        realtime_buses=realtime_buses,
        alerts=alerts,
    )


def _register_coverage_tools(server: MCPServer[AppContext]) -> None:
    @server.tool(annotations=_READ_ONLY_ANNOTATIONS)
    async def list_coverage(
        ctx: Context[AppContext, Any],
        include_cache_status: Annotated[
            bool,
            Field(description="Include local SQLite cache status, counts, and calendar date bounds for GTFS feeds."),
        ] = True,
    ) -> dict[str, Any]:
        """List Lombardia operator coverage, BusOne state, busone_rt_feeds, and GTFS catalog/cache status."""
        app = _get_app_context(ctx)

        async def _op() -> dict[str, Any]:
            if include_cache_status:
                gtfs_feeds = await asyncio.to_thread(app.gtfs.list_feeds_status)
            else:
                gtfs_feeds = [
                    {
                        **spec.to_dict(),
                        "enabled": (not spec.requires_busone) or app.config.enable_busone,
                    }
                    for spec in GTFS_FEEDS.values()
                ]
            return {
                "version": __version__,
                "busone_enabled": app.config.enable_busone,
                "busone_note": _format_busone_note(app.config.enable_busone),
                "cache_dir": str(app.config.cache_dir),
                "gtfs_ttl_hours": app.config.gtfs_ttl_hours,
                "gtfs_feeds": gtfs_feeds,
                "busone_rt_feeds": [
                    {**spec.to_dict(), "enabled": app.config.enable_busone} for spec in BUSONE_RT_FEEDS.values()
                ],
                "operator_coverage": get_operator_coverage(),
            }

        return await _run_tool(_op)


def _register_muoversi_tools(server: MCPServer[AppContext]) -> None:
    @server.tool(annotations=_READ_ONLY_ANNOTATIONS)
    async def plan_lombardia_trip(
        ctx: Context[AppContext, Any],
        origin: Annotated[str, Field(description="Origin stop name, station, or locality in Lombardia.")],
        destination: Annotated[str, Field(description="Destination stop name, station, or locality in Lombardia.")],
        origin_lat: Annotated[
            float | None,
            Field(description="Optional origin WGS84 latitude (provide together with origin_lon)."),
        ] = None,
        origin_lon: Annotated[
            float | None,
            Field(description="Optional origin WGS84 longitude (provide together with origin_lat)."),
        ] = None,
        destination_lat: Annotated[
            float | None,
            Field(description="Optional destination WGS84 latitude (provide together with destination_lon)."),
        ] = None,
        destination_lon: Annotated[
            float | None,
            Field(description="Optional destination WGS84 longitude (provide together with destination_lat)."),
        ] = None,
        date: Annotated[
            str | None,
            Field(description="Trip date in Europe/Rome (YYYY-MM-DD or DD/MM/YYYY; defaults to today)."),
        ] = None,
        time: Annotated[
            str | None,
            Field(description="Trip time in Europe/Rome (HH:MM or HH:MM:SS; defaults to now)."),
        ] = None,
        arrival_mode: Annotated[
            bool,
            Field(description="If true, interpret date/time as desired arrival time instead of departure time."),
        ] = False,
        modes: Annotated[
            list[str | int] | None,
            Field(
                description=(
                    "Optional transport modes (names or numeric codes): "
                    "'train'/1, 'metro'/2, 'bus'/3, 'tram'/4, 'ferry'/5, 'cableway'/6."
                )
            ),
        ] = None,
        max_distance_m: Annotated[
            int,
            Field(description="Maximum walking/transfer radius in meters (clamped to 1..50000)."),
        ] = 1000,
        limit: Annotated[int, Field(description="Maximum number of itineraries to return (1..20).")] = 5,
    ) -> dict[str, Any]:
        """Plan an intermodal public transport trip anywhere in Lombardia via Muoversi in Lombardia."""
        app = _get_app_context(ctx)
        return await _run_tool(
            lambda: app.muoversi.plan_trip(
                origin,
                destination,
                origin_lat=origin_lat,
                origin_lon=origin_lon,
                destination_lat=destination_lat,
                destination_lon=destination_lon,
                date=date,
                time=time,
                arrival_mode=arrival_mode,
                modes=modes,
                max_distance_m=max_distance_m,
                limit=limit,
            )
        )

    @server.tool(annotations=_READ_ONLY_ANNOTATIONS)
    async def search_lombardia_stops(
        ctx: Context[AppContext, Any],
        query: Annotated[
            str | None,
            Field(description="Search text for stops, lines, or localities (required when kind != 'nearby')."),
        ] = None,
        kind: Annotated[
            Literal["stops", "lines", "localities", "nearby"],
            Field(description="Search kind: 'stops', 'lines', 'localities', or 'nearby' (coordinate lookup)."),
        ] = "stops",
        lat: Annotated[
            float | None,
            Field(description="WGS84 latitude (applies only to kind='nearby', together with lon; rejected otherwise)."),
        ] = None,
        lon: Annotated[
            float | None,
            Field(
                description="WGS84 longitude (applies only to kind='nearby', together with lat; rejected otherwise)."
            ),
        ] = None,
        max_distance_m: Annotated[
            int,
            Field(description="Search radius in meters (applies only to kind='nearby'; clamped to 1..50000)."),
        ] = 500,
        modes: Annotated[
            list[str | int] | None,
            Field(
                description=(
                    "Optional transport mode filter (applies only to kind='nearby'; rejected otherwise): "
                    "'train'/1, 'metro'/2, 'bus'/3, 'tram'/4, 'ferry'/5, 'cableway'/6."
                )
            ),
        ] = None,
        limit: Annotated[int, Field(description="Maximum number of results to return (1..100).")] = 15,
    ) -> dict[str, Any]:
        """Search Lombardia stops, lines, localities, or stops nearby coordinates via Muoversi in Lombardia."""
        app = _get_app_context(ctx)
        return await _run_tool(
            lambda: app.muoversi.search(
                query=query,
                kind=kind,
                lat=lat,
                lon=lon,
                max_distance_m=max_distance_m,
                modes=modes,
                limit=limit,
            )
        )

    @server.tool(annotations=_READ_ONLY_ANNOTATIONS)
    async def get_lombardia_stop_timetable(
        ctx: Context[AppContext, Any],
        stop: Annotated[str, Field(description="Lombardia stop name.")],
        lat: Annotated[
            float | None,
            Field(description="Optional stop WGS84 latitude (provide together with lon to skip name resolution)."),
        ] = None,
        lon: Annotated[
            float | None,
            Field(description="Optional stop WGS84 longitude (provide together with lat)."),
        ] = None,
        date: Annotated[
            str | None,
            Field(description="Timetable date in Europe/Rome (YYYY-MM-DD or DD/MM/YYYY; defaults to today)."),
        ] = None,
        time: Annotated[
            str | None,
            Field(description="Start time in Europe/Rome (HH:MM or HH:MM:SS; defaults to now)."),
        ] = None,
        modes: Annotated[
            list[str | int] | None,
            Field(
                description=(
                    "Optional transport modes (names or numeric codes): "
                    "'train'/1, 'metro'/2, 'bus'/3, 'tram'/4, 'ferry'/5, 'cableway'/6."
                )
            ),
        ] = None,
        max_distance_m: Annotated[
            int,
            Field(description="Stop matching radius in meters (clamped to 1..50000)."),
        ] = 500,
        limit: Annotated[int, Field(description="Maximum number of departures to return (1..100).")] = 25,
    ) -> dict[str, Any]:
        """Get upcoming scheduled departures at any Lombardia stop via Muoversi in Lombardia."""
        app = _get_app_context(ctx)
        return await _run_tool(
            lambda: app.muoversi.get_stop_timetable(
                stop,
                lat=lat,
                lon=lon,
                date=date,
                time=time,
                modes=modes,
                max_distance_m=max_distance_m,
                limit=limit,
            )
        )


def _register_rail_tools(server: MCPServer[AppContext]) -> None:
    @server.tool(annotations=_READ_ONLY_ANNOTATIONS)
    async def search_rail_stations(
        ctx: Context[AppContext, Any],
        query: Annotated[str, Field(description="Rail station name or substring (accent-insensitive).")],
        limit: Annotated[int, Field(description="Maximum number of stations to return (1..100).")] = 15,
    ) -> dict[str, Any]:
        """Search Lombardia and Italian rail stations (merged Trenord + ViaggiaTreno registry)."""
        app = _get_app_context(ctx)
        return await _run_tool(lambda: app.rail.search_stations(query, limit=limit))

    @server.tool(annotations=_READ_ONLY_ANNOTATIONS)
    async def get_station_board(
        ctx: Context[AppContext, Any],
        station: Annotated[str, Field(description="ViaggiaTreno station S-code (e.g. 'S01700') or station name.")],
        board_type: Annotated[
            Literal["departures", "arrivals"],
            Field(description="Station board direction: 'departures' or 'arrivals'."),
        ] = "departures",
        date: Annotated[
            str | None,
            Field(description="Board date in Europe/Rome (YYYY-MM-DD or DD/MM/YYYY; defaults to today)."),
        ] = None,
        time: Annotated[
            str | None,
            Field(description="Board reference time in Europe/Rome (HH:MM or HH:MM:SS; defaults to now)."),
        ] = None,
        limit: Annotated[int, Field(description="Maximum number of trains to return (1..100).")] = 20,
    ) -> dict[str, Any]:
        """Get live departures or arrivals board for a rail station (S-code or name) via ViaggiaTreno."""
        app = _get_app_context(ctx)

        async def _op() -> dict[str, Any]:
            dt = _parse_rome_datetime(date, time)
            return await app.rail.get_station_board(
                station,
                board_type=board_type,
                dt=dt,
                limit=limit,
            )

        return await _run_tool(_op)

    @server.tool(annotations=_READ_ONLY_ANNOTATIONS)
    async def get_train_status(
        ctx: Context[AppContext, Any],
        train_number: Annotated[str | int, Field(description="Train number (digits, e.g. '2227' or 2227).")],
        origin_station_id: Annotated[
            str | None,
            Field(description="Optional ViaggiaTreno origin station S-code to disambiguate duplicate train numbers."),
        ] = None,
    ) -> dict[str, Any]:
        """Track a live Trenord, FerrovieNord, or Trenitalia train by number via ViaggiaTreno."""
        app = _get_app_context(ctx)
        return await _run_tool(
            lambda: app.rail.get_train_status(
                train_number,
                origin_station_id=origin_station_id,
            )
        )

    @server.tool(annotations=_READ_ONLY_ANNOTATIONS)
    async def plan_rail_trip(
        ctx: Context[AppContext, Any],
        origin: Annotated[str | int, Field(description="Origin station name or LeFrecce numeric station ID.")],
        destination: Annotated[
            str | int, Field(description="Destination station name or LeFrecce numeric station ID.")
        ],
        date: Annotated[
            str | None,
            Field(description="Departure date in Europe/Rome (YYYY-MM-DD or DD/MM/YYYY; defaults to today)."),
        ] = None,
        time: Annotated[
            str | None,
            Field(description="Departure time in Europe/Rome (HH:MM or HH:MM:SS; defaults to now)."),
        ] = None,
        adults: Annotated[int, Field(description="Number of adult passengers (>= 1).")] = 1,
        regional_only: Annotated[bool, Field(description="Restrict itineraries to regional/suburban trains.")] = False,
        direct_only: Annotated[bool, Field(description="Restrict itineraries to direct trains only.")] = False,
        limit: Annotated[int, Field(description="Maximum number of itineraries to return (1..20).")] = 5,
    ) -> dict[str, Any]:
        """Plan rail itineraries and fares (Trenitalia + Trenord/FNM) via LeFrecce."""
        app = _get_app_context(ctx)
        return await _run_tool(
            lambda: app.rail.plan_rail_trip(
                origin,
                destination,
                date=date,
                time=time,
                adults=adults,
                regional_only=regional_only,
                direct_only=direct_only,
                limit=limit,
            )
        )

    @server.tool(annotations=_READ_ONLY_ANNOTATIONS)
    async def get_trenord_direttrici(
        ctx: Context[AppContext, Any],
        query: Annotated[
            str | None,
            Field(description="Optional filter matching direttrice code or description (e.g. 'D001', 'Bergamo')."),
        ] = None,
        alerts_only: Annotated[
            bool,
            Field(description="If true, return only direttrici with active alerts or severity > 0."),
        ] = False,
        news_limit: Annotated[
            int,
            Field(description="Maximum number of news notices per direttrice (0..20)."),
        ] = 3,
    ) -> dict[str, Any]:
        """Get live service status, severity codes, and notices across all 42 Trenord direttrici."""
        app = _get_app_context(ctx)
        return await _run_tool(
            lambda: app.rail.get_trenord_direttrici(
                query=query,
                alerts_only=alerts_only,
                news_limit=news_limit,
            )
        )


def _register_realtime_bus_tools(server: MCPServer[AppContext]) -> None:
    @server.tool(annotations=_READ_ONLY_ANNOTATIONS)
    async def get_bus_realtime(
        ctx: Context[AppContext, Any],
        operator: Annotated[
            BusOneOperator,
            Field(description="BusOne GTFS-RT Lombardia operator slug."),
        ],
        data_type: Annotated[
            Literal["both", "trip_updates", "vehicle_positions"],
            Field(description="GTFS-RT section(s) to fetch: 'both', 'trip_updates', or 'vehicle_positions'."),
        ] = "both",
        route_id: Annotated[
            str | None,
            Field(description="Optional case-insensitive route_id substring filter."),
        ] = None,
        stop_id: Annotated[str | None, Field(description="Optional exact stop_id filter.")] = None,
        trip_id: Annotated[str | None, Field(description="Optional exact trip_id filter.")] = None,
        lat: Annotated[
            float | None,
            Field(
                description=(
                    "Optional WGS84 latitude for vehicle_positions proximity sorting/filtering "
                    "(with lon; rejected when data_type='trip_updates')."
                )
            ),
        ] = None,
        lon: Annotated[
            float | None,
            Field(
                description=(
                    "Optional WGS84 longitude for vehicle_positions proximity sorting/filtering "
                    "(with lat; rejected when data_type='trip_updates')."
                )
            ),
        ] = None,
        radius_km: Annotated[
            float | None,
            Field(
                description=(
                    "Optional max distance in km (> 0 and <= 500) for vehicle_positions filtering "
                    "(requires lat and lon; rejected when data_type='trip_updates')."
                )
            ),
        ] = None,
        limit: Annotated[int, Field(description="Maximum items returned per feed section (1..100).")] = 25,
    ) -> dict[str, Any]:
        """Get live GTFS-RT bus TripUpdates/VehiclePositions (arriva, brescia, autoguidovie, starmobility, asf)."""
        app = _get_app_context(ctx)
        return await _run_tool(
            lambda: app.realtime_buses.get_bus_realtime(
                operator,
                data_type=data_type,
                route_id=route_id,
                stop_id=stop_id,
                trip_id=trip_id,
                lat=lat,
                lon=lon,
                radius_km=radius_km,
                limit=limit,
            )
        )

    @server.tool(annotations=_READ_ONLY_ANNOTATIONS)
    async def get_apam_realtime(
        ctx: Context[AppContext, Any],
        stop: Annotated[str, Field(description="APAM Mantova stop name or stop code.")],
        date: Annotated[
            str | None,
            Field(description="Query date in Europe/Rome (YYYY-MM-DD or DD/MM/YYYY; defaults to today)."),
        ] = None,
        time: Annotated[
            str | None,
            Field(description="Query time in Europe/Rome (HH:MM or HH:MM:SS; defaults to now)."),
        ] = None,
        limit: Annotated[int, Field(description="Maximum incoming bus trips to return (1..100).")] = 20,
    ) -> dict[str, Any]:
        """Get live incoming bus wait durations, countdowns, and estimated arrivals for an APAM Mantova stop."""
        app = _get_app_context(ctx)
        return await _run_tool(
            lambda: app.realtime_buses.get_apam_realtime(
                stop,
                date=date,
                time=time,
                limit=limit,
            )
        )

    @server.tool(annotations=_READ_ONLY_ANNOTATIONS)
    async def get_bikemi_stations(
        ctx: Context[AppContext, Any],
        query: Annotated[
            str | None,
            Field(description="Optional station name, address, or station_id filter."),
        ] = None,
        lat: Annotated[
            float | None,
            Field(description="Optional WGS84 latitude for proximity filtering/sorting (with lon)."),
        ] = None,
        lon: Annotated[
            float | None,
            Field(description="Optional WGS84 longitude for proximity filtering/sorting (with lat)."),
        ] = None,
        radius_km: Annotated[
            float | None,
            Field(
                description=(
                    "Optional search radius in km (> 0 and <= 500); requires lat and lon, "
                    "defaults to 1.0 km when coordinates are provided."
                )
            ),
        ] = None,
        limit: Annotated[int, Field(description="Maximum number of stations to return (1..100).")] = 15,
    ) -> dict[str, Any]:
        """Get live Milano BikeMi bike/e-bike/dock availability by query or coordinates."""
        app = _get_app_context(ctx)
        return await _run_tool(
            lambda: app.realtime_buses.get_bikemi_stations(
                query=query,
                lat=lat,
                lon=lon,
                radius_km=radius_km,
                limit=limit,
            )
        )


def _register_alert_tools(server: MCPServer[AppContext]) -> None:
    @server.tool(annotations=_READ_ONLY_ANNOTATIONS)
    async def get_lombardia_alerts(
        ctx: Context[AppContext, Any],
        sources: Annotated[
            list[AlertSourceLiteral] | None,
            Field(
                description=(
                    "Optional subset of sources: 'atm', 'trenord', 'autoguidovie', "
                    "'navigazione_laghi', 'muoversi' (defaults to all)."
                )
            ),
        ] = None,
        lang: Annotated[
            Literal["it", "en"],
            Field(description="Language for ATM alert banner and Metro M1-M5 status ('it' or 'en')."),
        ] = "it",
        limit_per_source: Annotated[
            int,
            Field(description="Maximum alerts returned per source (1..100)."),
        ] = 10,
    ) -> dict[str, Any]:
        """Aggregate live alerts & ATM Metro M1-M5 status (atm, trenord, autoguidovie, navigazione_laghi, muoversi)."""
        app = _get_app_context(ctx)
        source_list = [str(s) for s in sources] if sources is not None else None
        return await _run_tool(
            lambda: app.alerts.get_lombardia_alerts(
                sources=source_list,
                lang=lang,
                limit_per_source=limit_per_source,
            )
        )


def _register_gtfs_tools(server: MCPServer[AppContext]) -> None:
    @server.tool(annotations=_READ_ONLY_ANNOTATIONS)
    async def gtfs_search(
        ctx: Context[AppContext, Any],
        feed_id: Annotated[GtfsFeedId, Field(description="Static GTFS feed identifier.")],
        kind: Annotated[
            Literal["stops", "routes"],
            Field(description="Entity kind to search: 'stops' or 'routes'."),
        ] = "stops",
        query: Annotated[
            str | None,
            Field(
                description=(
                    "Optional text filter matching stop_id/stop_code/stop_name or "
                    "route_id/route_short_name/route_long_name."
                )
            ),
        ] = None,
        lat: Annotated[
            float | None,
            Field(
                description=(
                    "Optional WGS84 latitude for proximity search "
                    "(applies only to kind='stops', with lon; rejected for kind='routes')."
                )
            ),
        ] = None,
        lon: Annotated[
            float | None,
            Field(
                description=(
                    "Optional WGS84 longitude for proximity search "
                    "(applies only to kind='stops', with lat; rejected for kind='routes')."
                )
            ),
        ] = None,
        radius_km: Annotated[
            float | None,
            Field(
                description=(
                    "Optional search radius in km (> 0 and <= 500) for kind='stops'; requires lat and lon, "
                    "defaults to 1.0 km when coordinates are provided. Rejected for kind='routes'."
                )
            ),
        ] = None,
        limit: Annotated[int, Field(description="Maximum matches to return (1..100).")] = 20,
        refresh: Annotated[
            bool,
            Field(description="If true, bypass local cache TTL and revalidate/redownload the GTFS archive."),
        ] = False,
    ) -> dict[str, Any]:
        """Search stops or routes in a locally indexed static GTFS feed (downloads lazily on demand)."""
        app = _get_app_context(ctx)
        return await _run_tool(
            lambda: app.gtfs.search(
                feed_id,
                kind=kind,
                query=query,
                lat=lat,
                lon=lon,
                radius_km=radius_km,
                limit=limit,
                refresh=refresh,
            )
        )

    @server.tool(annotations=_READ_ONLY_ANNOTATIONS)
    async def gtfs_stop_ephemeris(
        ctx: Context[AppContext, Any],
        feed_id: Annotated[GtfsFeedId, Field(description="Static GTFS feed identifier.")],
        stop: Annotated[
            str | int,
            Field(description="Stop identifier: exact stop_id, stop_code, or stop name (expands parent_station hubs)."),
        ],
        date: Annotated[
            str | None,
            Field(
                description=(
                    "Service date in Europe/Rome (YYYY-MM-DD, DD/MM/YYYY, or YYYYMMDD; blank/None defaults to today)."
                )
            ),
        ] = None,
        start_time: Annotated[
            str | None,
            Field(
                description="Window start time (HH:MM[:SS] or 24:00[:00]; blank/None defaults to current Rome time)."
            ),
        ] = None,
        end_time: Annotated[
            str | None,
            Field(
                description=(
                    "Window end time (HH:MM[:SS] or 24:00[:00]; blank/None defaults to start_time + 2h; "
                    "end_time < start_time queries cross-midnight)."
                )
            ),
        ] = None,
        route_short_name: Annotated[
            str | int | None,
            Field(
                description=(
                    "Optional route filter matching route_short_name or route_id (e.g. 'M1' or 90 on ATM Milano)."
                )
            ),
        ] = None,
        include_arrivals: Annotated[
            bool,
            Field(
                description=(
                    "If true, include terminus / drop-off-only (pickup_type=1) arrivals; "
                    "default false returns boardable departures only."
                )
            ),
        ] = False,
        limit: Annotated[int, Field(description="Maximum departures to return (1..200).")] = 30,
        refresh: Annotated[
            bool,
            Field(description="If true, bypass local cache TTL and revalidate/redownload the GTFS archive."),
        ] = False,
    ) -> dict[str, Any]:
        """Compute exact scheduled GTFS departures/ephemeris at a stop with calendar, DST & overnight support."""
        app = _get_app_context(ctx)
        return await _run_tool(
            lambda: app.gtfs.stop_ephemeris(
                feed_id,
                stop,
                date=date,
                start_time=start_time,
                end_time=end_time,
                route_short_name=route_short_name,
                include_arrivals=include_arrivals,
                limit=limit,
                refresh=refresh,
            )
        )


def create_server(
    config: Config | None = None,
    *,
    http_client: HttpClient | None = None,
) -> MCPServer[AppContext]:
    """Create and configure the tpl-lombardia-mcp server with all 15 transit tools."""
    if http_client is not None:
        if config is not None and config != http_client.config:
            raise ValueError("Provided config does not match http_client.config.")
        resolved_config = http_client.config
    else:
        resolved_config = config if config is not None else Config.from_env()

    @asynccontextmanager
    async def lifespan(_server: MCPServer[AppContext]) -> AsyncGenerator[AppContext, None]:
        if http_client is not None:
            yield _build_app_context(resolved_config, http_client)
        else:
            async with HttpClient(resolved_config) as http:
                yield _build_app_context(resolved_config, http)

    server: MCPServer[AppContext] = MCPServer(
        name="tpl-lombardia-mcp",
        instructions=SERVER_INSTRUCTIONS,
        version=__version__,
        lifespan=lifespan,
    )
    _register_coverage_tools(server)
    _register_muoversi_tools(server)
    _register_rail_tools(server)
    _register_realtime_bus_tools(server)
    _register_alert_tools(server)
    _register_gtfs_tools(server)
    return server


def main() -> None:
    """Run the tpl-lombardia-mcp server over stdio transport."""
    create_server().run(transport="stdio")


__all__ = [
    "SERVER_INSTRUCTIONS",
    "AlertSourceLiteral",
    "AppContext",
    "BusOneOperator",
    "GtfsFeedId",
    "create_server",
    "main",
]
