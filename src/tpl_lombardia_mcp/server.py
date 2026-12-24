"""MCP server entrypoint and 15 tool registrations for tpl-lombardia-mcp."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from mcp.server.mcpserver import Context, MCPServer

from . import __version__
from .alerts import AlertsClient
from .config import BUSONE_RT_FEEDS, GTFS_FEEDS, OPERATOR_COVERAGE, ROME_TZ, Config
from .gtfs import GtfsEngine
from .http_client import HttpClient, UpstreamError, rome_now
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
    has_date = date_str is not None and bool(date_str.strip())
    has_time = time_str is not None and bool(time_str.strip())
    if not has_date and not has_time:
        return None

    now = rome_now()
    if has_date:
        assert date_str is not None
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

    if has_time:
        assert time_str is not None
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


def _get_app_context(ctx: Context[AppContext, Any]) -> AppContext:
    return ctx.request_context.lifespan_context


async def _run_tool(fn: Callable[[], Awaitable[dict[str, Any]]]) -> dict[str, Any]:
    """Execute a tool coroutine, converting UpstreamError and ValueError into structured payloads."""
    try:
        return await fn()
    except UpstreamError as err:
        return {"error": err.to_dict()}
    except ValueError as err:
        return {"error": {"source": "input", "message": str(err)}}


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


def create_server(
    config: Config | None = None,
    *,
    http_client: HttpClient | None = None,
) -> MCPServer[AppContext]:
    """Create and configure the tpl-lombardia-mcp server with all 15 transit tools."""
    resolved_config = (
        config
        if config is not None
        else (http_client.config if http_client is not None else Config.from_env())
    )

    @asynccontextmanager
    async def lifespan(_server: MCPServer[AppContext]) -> AsyncIterator[AppContext]:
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

    @server.tool()
    async def list_coverage(
        ctx: Context[AppContext, Any],
        include_cache_status: bool = True,
    ) -> dict[str, Any]:
        """List Lombardia operator coverage, BusOne runtime state, and GTFS feed catalog/cache status."""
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
                "busone_note": (
                    "BusOne proxy is enabled for personal/non-commercial use (X-BusOne-Use: personal). "
                    "Set TPL_LOMBARDIA_ENABLE_BUSONE=0 for commercial deployments."
                    if app.config.enable_busone
                    else "BusOne proxy is disabled (TPL_LOMBARDIA_ENABLE_BUSONE=0); "
                    "only official feeds and native public APIs are active."
                ),
                "cache_dir": str(app.config.cache_dir),
                "gtfs_ttl_hours": app.config.gtfs_ttl_hours,
                "gtfs_feeds": gtfs_feeds,
                "busone_rt_feeds": [
                    {**spec.to_dict(), "enabled": app.config.enable_busone}
                    for spec in BUSONE_RT_FEEDS.values()
                ],
                "operator_coverage": OPERATOR_COVERAGE,
            }

        return await _run_tool(_op)

    @server.tool()
    async def plan_lombardia_trip(
        ctx: Context[AppContext, Any],
        origin: str,
        destination: str,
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

    @server.tool()
    async def search_lombardia_stops(
        ctx: Context[AppContext, Any],
        query: str | None = None,
        kind: str = "stops",
        lat: float | None = None,
        lon: float | None = None,
        max_distance_m: int = 500,
        modes: list[str] | None = None,
        limit: int = 15,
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

    @server.tool()
    async def get_lombardia_stop_timetable(
        ctx: Context[AppContext, Any],
        stop: str,
        lat: float | None = None,
        lon: float | None = None,
        date: str | None = None,
        time: str | None = None,
        modes: list[str] | None = None,
        max_distance_m: int = 500,
        limit: int = 25,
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

    @server.tool()
    async def search_rail_stations(
        ctx: Context[AppContext, Any],
        query: str,
        limit: int = 15,
    ) -> dict[str, Any]:
        """Search Lombardia and Italian rail stations (merged Trenord + ViaggiaTreno registry)."""
        app = _get_app_context(ctx)
        return await _run_tool(lambda: app.rail.search_stations(query, limit=limit))

    @server.tool()
    async def get_station_board(
        ctx: Context[AppContext, Any],
        station: str,
        board_type: str = "departures",
        date: str | None = None,
        time: str | None = None,
        limit: int = 20,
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

    @server.tool()
    async def get_train_status(
        ctx: Context[AppContext, Any],
        train_number: str,
        origin_station_id: str | None = None,
    ) -> dict[str, Any]:
        """Track a live Trenord, FerrovieNord, or Trenitalia train by number via ViaggiaTreno."""
        app = _get_app_context(ctx)
        return await _run_tool(
            lambda: app.rail.get_train_status(
                train_number,
                origin_station_id=origin_station_id,
            )
        )

    @server.tool()
    async def plan_rail_trip(
        ctx: Context[AppContext, Any],
        origin: str,
        destination: str,
        date: str | None = None,
        time: str | None = None,
        adults: int = 1,
        regional_only: bool = False,
        direct_only: bool = False,
        limit: int = 5,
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

    @server.tool()
    async def get_trenord_direttrici(
        ctx: Context[AppContext, Any],
        query: str | None = None,
        alerts_only: bool = False,
        news_limit: int = 3,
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

    @server.tool()
    async def get_bus_realtime(
        ctx: Context[AppContext, Any],
        operator: str,
        data_type: str = "both",
        route_id: str | None = None,
        stop_id: str | None = None,
        trip_id: str | None = None,
        lat: float | None = None,
        lon: float | None = None,
        radius_km: float | None = None,
        limit: int = 25,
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

    @server.tool()
    async def get_apam_realtime(
        ctx: Context[AppContext, Any],
        stop: str,
        date: str | None = None,
        time: str | None = None,
        limit: int = 20,
    ) -> dict[str, Any]:
        """Get live incoming bus countdowns for an APAM Mantova stop (name or stop code)."""
        app = _get_app_context(ctx)
        return await _run_tool(
            lambda: app.realtime_buses.get_apam_realtime(
                stop,
                date=date,
                time=time,
                limit=limit,
            )
        )

    @server.tool()
    async def get_bikemi_stations(
        ctx: Context[AppContext, Any],
        query: str | None = None,
        lat: float | None = None,
        lon: float | None = None,
        radius_km: float = 1.0,
        limit: int = 15,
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

    @server.tool()
    async def get_lombardia_alerts(
        ctx: Context[AppContext, Any],
        sources: list[str] | None = None,
        lang: str = "it",
        limit_per_source: int = 10,
    ) -> dict[str, Any]:
        """Aggregate live alerts & ATM Metro M1-M5 status (atm, trenord, autoguidovie, navigazione_laghi, muoversi)."""
        app = _get_app_context(ctx)
        return await _run_tool(
            lambda: app.alerts.get_lombardia_alerts(
                sources=sources,
                lang=lang,
                limit_per_source=limit_per_source,
            )
        )

    @server.tool()
    async def gtfs_search(
        ctx: Context[AppContext, Any],
        feed_id: str,
        kind: str = "stops",
        query: str | None = None,
        lat: float | None = None,
        lon: float | None = None,
        radius_km: float = 1.0,
        limit: int = 20,
        refresh: bool = False,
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

    @server.tool()
    async def gtfs_stop_ephemeris(
        ctx: Context[AppContext, Any],
        feed_id: str,
        stop: str,
        date: str | None = None,
        start_time: str | None = None,
        end_time: str | None = None,
        route_short_name: str | None = None,
        limit: int = 30,
        refresh: bool = False,
    ) -> dict[str, Any]:
        """Compute exact scheduled GTFS departures/ephemeris at a stop with full calendar & overnight support."""
        app = _get_app_context(ctx)
        return await _run_tool(
            lambda: app.gtfs.stop_ephemeris(
                feed_id,
                stop,
                date=date,
                start_time=start_time,
                end_time=end_time,
                route_short_name=route_short_name,
                limit=limit,
                refresh=refresh,
            )
        )

    return server


def main() -> None:
    """Run the tpl-lombardia-mcp server over stdio transport."""
    create_server().run(transport="stdio")


__all__ = [
    "AppContext",
    "SERVER_INSTRUCTIONS",
    "create_server",
    "main",
]
