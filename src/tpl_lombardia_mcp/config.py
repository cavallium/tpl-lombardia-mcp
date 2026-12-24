"""Configuration, verified feed catalogs, and Lombardia operator coverage metadata."""

from __future__ import annotations

import math
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from . import __version__

ROME_TZ = ZoneInfo("Europe/Rome")

# BusOne identification headers: X-BusOne-Use is intentionally hardcoded to "personal"
# and never configurable to commercial so non-commercial feeds cannot be misrepresented.
BUSONE_CLIENT_HEADER = "tpl-lombardia-mcp (https://github.com/cavallium/tpl-lombardia-mcp)"
BUSONE_USE_HEADER = "personal"

DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    f"(KHTML, like Gecko) tpl-lombardia-mcp/{__version__} "
    "(+https://github.com/cavallium/tpl-lombardia-mcp)"
)

_FALSY_VALUES = frozenset({"0", "false", "no", "off"})
_TRUTHY_VALUES = frozenset({"1", "true", "yes", "on"})


def _default_cache_dir() -> Path:
    xdg_cache = os.environ.get("XDG_CACHE_HOME", "").strip()
    if xdg_cache:
        return Path(xdg_cache).expanduser() / "tpl-lombardia-mcp"
    return Path.home() / ".cache" / "tpl-lombardia-mcp"


def _parse_bool_env(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    normalized = raw.strip().lower()
    if not normalized:
        return default
    if normalized in _FALSY_VALUES:
        return False
    if normalized in _TRUTHY_VALUES:
        return True
    raise ValueError(f"Invalid boolean value for {name}: {raw!r}. Expected one of 1/true/yes/on or 0/false/no/off.")


def _parse_float_env(
    name: str,
    default: float,
    *,
    allow_zero: bool = False,
    max_value: float | None = None,
) -> float:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        value = float(raw.strip())
    except ValueError as exc:
        raise ValueError(f"Invalid numeric value for {name}: {raw!r}.") from exc
    if not math.isfinite(value):
        raise ValueError(f"{name} must be a finite number, got {raw!r}.")
    if allow_zero:
        if value < 0:
            raise ValueError(f"{name} must be >= 0, got {value}.")
    elif value <= 0:
        raise ValueError(f"{name} must be > 0, got {value}.")
    if max_value is not None and value > max_value:
        raise ValueError(f"{name} must be <= {max_value}, got {value}.")
    return value


@dataclass(frozen=True, slots=True)
class Config:
    """Runtime configuration for tpl-lombardia-mcp."""

    cache_dir: Path
    enable_busone: bool = True
    gtfs_ttl_hours: float = 24.0
    http_timeout: float = 20.0
    gtfs_download_timeout: float = 120.0
    user_agent: str = DEFAULT_USER_AGENT

    @classmethod
    def from_env(cls) -> Config:
        """Load configuration from environment variables with safe defaults."""
        raw_cache_dir = os.environ.get("TPL_LOMBARDIA_CACHE_DIR", "").strip()
        cache_dir = Path(raw_cache_dir).expanduser() if raw_cache_dir else _default_cache_dir()
        return cls(
            cache_dir=cache_dir,
            enable_busone=_parse_bool_env("TPL_LOMBARDIA_ENABLE_BUSONE", True),
            gtfs_ttl_hours=_parse_float_env(
                "TPL_LOMBARDIA_GTFS_TTL_HOURS",
                24.0,
                allow_zero=True,
                max_value=87600.0,
            ),
            http_timeout=_parse_float_env("TPL_LOMBARDIA_HTTP_TIMEOUT", 20.0, max_value=3600.0),
            gtfs_download_timeout=_parse_float_env(
                "TPL_LOMBARDIA_GTFS_DOWNLOAD_TIMEOUT",
                120.0,
                max_value=3600.0,
            ),
            user_agent=DEFAULT_USER_AGENT,
        )


@dataclass(frozen=True, slots=True)
class GtfsFeedSpec:
    """Metadata specification for a verified static GTFS feed."""

    feed_id: str
    name: str
    url: str
    bacino: str
    operators: tuple[str, ...]
    license: str
    attribution: str
    requires_busone: bool
    commercial_allowed: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "feed_id": self.feed_id,
            "name": self.name,
            "url": self.url,
            "bacino": self.bacino,
            "operators": list(self.operators),
            "license": self.license,
            "attribution": self.attribution,
            "requires_busone": self.requires_busone,
            "commercial_allowed": self.commercial_allowed,
        }


@dataclass(frozen=True, slots=True)
class BusOneRtFeedSpec:
    """Metadata specification for a verified BusOne Lombardia bus GTFS-RT feed."""

    slug: str
    name: str
    bacino: str
    trip_updates_url: str
    vehicle_positions_url: str
    status_url: str
    attribution: str
    commercial_allowed: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "slug": self.slug,
            "name": self.name,
            "bacino": self.bacino,
            "trip_updates_url": self.trip_updates_url,
            "vehicle_positions_url": self.vehicle_positions_url,
            "status_url": self.status_url,
            "attribution": self.attribution,
            "commercial_allowed": self.commercial_allowed,
        }


GTFS_FEEDS: dict[str, GtfsFeedSpec] = {
    # Official no-auth feeds (always enabled, commercial use permitted)
    "atm": GtfsFeedSpec(
        feed_id="atm",
        name="ATM Milano (Metro M1-M5, tram, bus)",
        url="https://dati.comune.milano.it/gtfs.zip",
        bacino="Milano, Monza e Brianza, Lodi, Pavia",
        operators=("ATM", "AMAT Milano"),
        license="CC BY 4.0",
        attribution="Comune di Milano / AMAT / ATM (CC BY 4.0)",
        requires_busone=False,
        commercial_allowed=True,
    ),
    "trenord": GtfsFeedSpec(
        feed_id="trenord",
        name="Trenord + TILO + FerrovieNord (Lombardia Rail)",
        url="https://www.dati.lombardia.it/download/3z4k-mxz9/application%2Fzip",
        bacino="Regionale Lombardia (Ferroviario)",
        operators=("Trenord", "TILO", "FerrovieNord"),
        license="CC BY 4.0",
        attribution="Regione Lombardia Open Data / Trenord (CC BY 4.0)",
        requires_busone=False,
        commercial_allowed=True,
    ),
    "varesine": GtfsFeedSpec(
        feed_id="varesine",
        name="Autolinee Varesine / CTPI (Varese)",
        url="https://www.ctpi.it/Google_Transit/google_transit.zip",
        bacino="Como, Lecco, Varese",
        operators=("Autolinee Varesine", "CTPI", "Castano Turismo"),
        license="Public",
        attribution="Autolinee Varesine / CTPI",
        requires_busone=False,
        commercial_allowed=True,
    ),
    # BusOne Proxy feeds (gated by TPL_LOMBARDIA_ENABLE_BUSONE)
    "arriva": GtfsFeedSpec(
        feed_id="arriva",
        name="Arriva Italia Lombardia (Cremona KM & Brescia SIA/SAIA; minimal Bergamo, no Lecco)",
        url="https://proxy.busone.app/arriva/gtfs.zip",
        bacino="Brescia, Cremona (minimal Bergamo; no Lecco)",
        operators=("Arriva Italia", "KM Cremona", "SIA/SAIA Brescia", "SAB Bergamo (minimal)"),
        license=(
            "Upstream BusOne permits commercial use with attribution; this server hardcodes "
            "X-BusOne-Use: personal and TPL_LOMBARDIA_ENABLE_BUSONE=0 disables all BusOne feeds"
        ),
        attribution="BusOne (https://busone.app) / Arriva Italia",
        requires_busone=True,
        commercial_allowed=True,
    ),
    "italo": GtfsFeedSpec(
        feed_id="italo",
        name="Italo AV (High-Speed Rail)",
        url="https://proxy.busone.app/italo/gtfs.zip",
        bacino="Nazionale (Alta Velocità)",
        operators=("Italo NTV",),
        license=(
            "Upstream BusOne permits commercial use with attribution; this server hardcodes "
            "X-BusOne-Use: personal and TPL_LOMBARDIA_ENABLE_BUSONE=0 disables all BusOne feeds"
        ),
        attribution="BusOne (https://busone.app) / Italo NTV",
        requires_busone=True,
        commercial_allowed=True,
    ),
    "brescia": GtfsFeedSpec(
        feed_id="brescia",
        name="Brescia Trasporti / Brescia Mobilità (Metro + Bus)",
        url="https://proxy.busone.app/brescia/gtfs.zip",
        bacino="Brescia",
        operators=("Brescia Trasporti", "Brescia Mobilità"),
        license="Personal / Non-Commercial / NGO only (BusOne Proxy)",
        attribution="BusOne (https://busone.app) / Brescia Trasporti",
        requires_busone=True,
        commercial_allowed=False,
    ),
    "autoguidovie": GtfsFeedSpec(
        feed_id="autoguidovie",
        name="Autoguidovie Lombardia (MI SE/SW, Monza Brianza, Cremona, Crema, Pavia, Paderno)",
        url="https://proxy.busone.app/autoguidovie/gtfs.zip",
        bacino="Milano, Monza e Brianza, Lodi, Pavia, Cremona",
        operators=("Autoguidovie",),
        license="Personal / Non-Commercial / NGO only (BusOne Proxy)",
        attribution="BusOne (https://busone.app) / Autoguidovie",
        requires_busone=True,
        commercial_allowed=False,
    ),
    "starmobility": GtfsFeedSpec(
        feed_id="starmobility",
        name="STAR Mobility Lombardia (Lodi, Milano, Pavia)",
        url="https://proxy.busone.app/starmobility/gtfs.zip",
        bacino="Milano, Monza e Brianza, Lodi, Pavia",
        operators=("STAR Mobility",),
        license="Personal / Non-Commercial / NGO only (BusOne Proxy)",
        attribution="BusOne (https://busone.app) / STAR Mobility",
        requires_busone=True,
        commercial_allowed=False,
    ),
    "asf": GtfsFeedSpec(
        feed_id="asf",
        name="ASF Autolinee (Como)",
        url="https://proxy.busone.app/asf/gtfs.zip",
        bacino="Como, Lecco, Varese",
        operators=("ASF Autolinee",),
        license="Personal / Non-Commercial / NGO only (BusOne Proxy)",
        attribution="BusOne (https://busone.app) / ASF Autolinee",
        requires_busone=True,
        commercial_allowed=False,
    ),
    "trenitalia": GtfsFeedSpec(
        feed_id="trenitalia",
        name="Trenitalia Nazionale (CCISS/NAP via BusOne)",
        url="https://proxy.busone.app/trenitalia/gtfs.zip",
        bacino="Regionale e Nazionale (Ferroviario)",
        operators=("Trenitalia",),
        license="Personal / Non-Commercial / NGO only (BusOne Proxy)",
        attribution="BusOne (https://busone.app) / Trenitalia (via CCISS NAP)",
        requires_busone=True,
        commercial_allowed=False,
    ),
}


def _busone_rt_spec(
    slug: str,
    name: str,
    bacino: str,
    operator_attribution: str,
    *,
    commercial_allowed: bool,
) -> BusOneRtFeedSpec:
    return BusOneRtFeedSpec(
        slug=slug,
        name=name,
        bacino=bacino,
        trip_updates_url=f"https://proxy.busone.app/{slug}/gtfs-rt/trip-updates.json",
        vehicle_positions_url=f"https://proxy.busone.app/{slug}/gtfs-rt/vehicle-positions.json",
        status_url=f"https://proxy.busone.app/{slug}/status",
        attribution=f"BusOne (https://busone.app) / {operator_attribution}",
        commercial_allowed=commercial_allowed,
    )


# Strictly the 5 verified Lombardia bus GTFS-RT feeds on BusOne
BUSONE_RT_FEEDS: dict[str, BusOneRtFeedSpec] = {
    "arriva": _busone_rt_spec(
        slug="arriva",
        name="Arriva Italia Lombardia (predominantly Brescia/Garda/Cremona; minimal Bergamo SAB, no Lecco)",
        bacino="Brescia, Cremona (minimal Bergamo; no Lecco)",
        operator_attribution=(
            "Arriva Italia (upstream BusOne permits commercial use with attribution; "
            "this server hardcodes X-BusOne-Use: personal and TPL_LOMBARDIA_ENABLE_BUSONE=0 "
            "disables all BusOne feeds)"
        ),
        commercial_allowed=True,
    ),
    "brescia": _busone_rt_spec(
        slug="brescia",
        name="Brescia Trasporti / Brescia Mobilità",
        bacino="Brescia",
        operator_attribution="Brescia Trasporti",
        commercial_allowed=False,
    ),
    "autoguidovie": _busone_rt_spec(
        slug="autoguidovie",
        name="Autoguidovie Lombardia (MI SE/SW, Monza Brianza, Cremona, Crema, Pavia, Paderno)",
        bacino="Milano, Monza e Brianza, Lodi, Pavia, Cremona",
        operator_attribution="Autoguidovie",
        commercial_allowed=False,
    ),
    "starmobility": _busone_rt_spec(
        slug="starmobility",
        name="STAR Mobility Lombardia (Lodi, Milano, Pavia)",
        bacino="Milano, Monza e Brianza, Lodi, Pavia",
        operator_attribution="STAR Mobility",
        commercial_allowed=False,
    ),
    "asf": _busone_rt_spec(
        slug="asf",
        name="ASF Autolinee (Como)",
        bacino="Como, Lecco, Varese",
        operator_attribution="ASF Autolinee",
        commercial_allowed=False,
    ),
}


OPERATOR_COVERAGE: list[dict[str, Any]] = [
    # 1. Bacino Milano, Monza e Brianza, Lodi e Pavia
    {
        "bacino": "Milano, Monza e Brianza, Lodi, Pavia",
        "operator": "ATM Milano (Metro M1-M5, Tram, Bus)",
        "intermodal_planner": "supported (Muoversi in Lombardia /planner/api)",
        "static_gtfs": "supported (official feed 'atm', CC BY 4.0, dati.comune.milano.it)",
        "realtime": "partial (Metro M1-M5 live status via atm.it; surface stop wait-times unavailable)",
        "alerts": "supported (alert.atm.it + Metro status + ATM Infomobilità RSS)",
        "gaps_and_reasons": (
            "GiroMilano stop wait-time API is blocked by Akamai EdgeSuite WAF (HTTP 403). "
            "ATM E015 real-time surface/metro APIs require Regione Lombardia E015 registration."
        ),
    },
    {
        "bacino": "Milano, Monza e Brianza, Lodi, Pavia",
        "operator": "Autoguidovie (MI Sud-Est/Sud-Ovest, Monza Brianza, Pavia, Paderno)",
        "intermodal_planner": "supported (Muoversi in Lombardia /planner/api)",
        "static_gtfs": "supported via BusOne ('autoguidovie', personal/non-commercial)",
        "realtime": "supported via BusOne GTFS-RT ('autoguidovie': TripUpdates & VehiclePositions)",
        "alerts": (
            "supported (6 Autoguidovie RSS feeds with <linea> tags: cremona, milanosudest, "
            "monzabrianza, crema, paderno, milanosudovest + Muoversi notices; Pavia relies on "
            "Muoversi notices rather than a dedicated Autoguidovie RSS feed)"
        ),
        "gaps_and_reasons": (
            "agenziatpl.it lists Autoguidovie GTFS as unavailable. BusOne feed requires "
            "TPL_LOMBARDIA_ENABLE_BUSONE=1 and is limited to personal/non-commercial/NGO use."
        ),
    },
    {
        "bacino": "Milano, Monza e Brianza, Lodi, Pavia",
        "operator": "STAR Mobility (Lodi, Milano, Pavia)",
        "intermodal_planner": "supported (Muoversi in Lombardia /planner/api)",
        "static_gtfs": "supported via BusOne ('starmobility', personal/non-commercial)",
        "realtime": "supported via BusOne GTFS-RT ('starmobility': TripUpdates & VehiclePositions)",
        "alerts": "partial (Muoversi in Lombardia notices)",
        "gaps_and_reasons": (
            "Official usbshare.agenziatpl.it Nextcloud link returns HTTP 503 with unstable tokens. "
            "BusOne feed requires TPL_LOMBARDIA_ENABLE_BUSONE=1 (personal/non-commercial/NGO use)."
        ),
    },
    {
        "bacino": "Milano, Monza e Brianza, Lodi, Pavia",
        "operator": "Movibus, NET (Nord Est Trasporti), STAV, AirPullman, STIE",
        "intermodal_planner": "supported (Muoversi in Lombardia /planner/api stops, timetables, routing)",
        "static_gtfs": "unavailable (no working open GTFS ZIP)",
        "realtime": "unavailable (no public real-time API)",
        "alerts": "partial (Muoversi in Lombardia notices)",
        "gaps_and_reasons": (
            "usbshare.agenziatpl.it GTFS downloads return HTTP 503 Service Unavailable with unstable tokens, "
            "and STIE is listed as unavailable on agenziatpl.it. Movibus, NET, STIE, and partial STAV schedules "
            "publish only NeTEx Level 1 XML on CCISS NAP; AirPullman is absent from both CCISS NAP and BusOne."
        ),
    },
    # 2. Bacino di Bergamo
    {
        "bacino": "Bergamo",
        "operator": "ATB Bergamo & TEB Tram T1 (incl. Funicolari Città Alta & San Vigilio)",
        "intermodal_planner": "supported (Muoversi in Lombardia /planner/api stops, timetables, routing)",
        "static_gtfs": "unavailable (CCISS NAP NeTEx Level 1 XML only)",
        "realtime": "unavailable (WAF & E015 gated)",
        "alerts": "partial (Muoversi in Lombardia notices)",
        "gaps_and_reasons": (
            "atb.bergamo.it is protected by a Barracuda anti-bot JS challenge; official 'Orari partenze ATB 2.0' "
            "real-time API requires Regione Lombardia E015 registration. Static schedules are NeTEx-only on CCISS NAP."
        ),
    },
    {
        "bacino": "Bergamo",
        "operator": "Arriva Italia / SAB (Bergamo Trasporti Est/Ovest/Sud)",
        "intermodal_planner": "supported (Muoversi in Lombardia /planner/api)",
        "static_gtfs": (
            "partial (minimal via BusOne 'arriva' — predominantly Cremona/Brescia with only ~16 Bergamo stops; "
            "upstream commercial allowed with attribution, server hardcodes X-BusOne-Use: personal)"
        ),
        "realtime": (
            "partial via BusOne GTFS-RT ('arriva': live GPS predominantly Brescia/Garda/Cremona; minimal Bergamo SAB)"
        ),
        "alerts": "partial (Muoversi in Lombardia notices)",
        "gaps_and_reasons": (
            "Requires TPL_LOMBARDIA_ENABLE_BUSONE=1 (TPL_LOMBARDIA_ENABLE_BUSONE=0 globally disables all "
            "BusOne feeds including arriva and italo; this server hardcodes X-BusOne-Use: personal). "
            "BusOne 'arriva' GTFS/GTFS-RT predominantly covers Cremona and Brescia with only minimal Bergamo stops "
            "(~16 stops); full Bergamo SAB and consortium partners (TBSO/Locatelli) schedules are published on "
            "CCISS NAP as NeTEx Level 1 XML (use Muoversi in Lombardia /planner/api for full Bergamo timetables)."
        ),
    },
    # 3. Bacino di Brescia
    {
        "bacino": "Brescia",
        "operator": "Brescia Trasporti / Brescia Mobilità (Metro + Bus)",
        "intermodal_planner": "supported (Muoversi in Lombardia /planner/api)",
        "static_gtfs": "supported via BusOne ('brescia', personal/non-commercial)",
        "realtime": "supported via BusOne GTFS-RT ('brescia': TripUpdates & VehiclePositions)",
        "alerts": "partial (Muoversi in Lombardia notices)",
        "gaps_and_reasons": (
            "Direct bresciamobilita.it returns HTTP 403 Akamai EdgeSuite WAF. BusOne proxy provides "
            "working GTFS & GTFS-RT when TPL_LOMBARDIA_ENABLE_BUSONE=1 (personal/non-commercial/NGO only)."
        ),
    },
    {
        "bacino": "Brescia",
        "operator": "Arriva Italia / SIA-SAIA (Trasporti Brescia Nord/Sud)",
        "intermodal_planner": "supported (Muoversi in Lombardia /planner/api)",
        "static_gtfs": (
            "supported via BusOne ('arriva'; upstream commercial allowed with attribution, "
            "server hardcodes X-BusOne-Use: personal)"
        ),
        "realtime": (
            "supported via BusOne GTFS-RT ('arriva': TripUpdates & VehiclePositions; "
            "predominantly Brescia/Garda/Cremona, minimal Bergamo SAB)"
        ),
        "alerts": "partial (Muoversi in Lombardia notices)",
        "gaps_and_reasons": (
            "Requires TPL_LOMBARDIA_ENABLE_BUSONE=1 (TPL_LOMBARDIA_ENABLE_BUSONE=0 globally disables all "
            "BusOne feeds including arriva and italo; this server hardcodes X-BusOne-Use: personal). "
            "Trasporti Brescia Nord/Sud schedules also exist on CCISS NAP as NeTEx Level 1 XML."
        ),
    },
    # 4. Bacino di Como, Lecco e Varese
    {
        "bacino": "Como, Lecco, Varese",
        "operator": "ASF Autolinee (Como)",
        "intermodal_planner": "supported (Muoversi in Lombardia /planner/api)",
        "static_gtfs": "supported via BusOne ('asf', personal/non-commercial)",
        "realtime": "supported via BusOne GTFS-RT ('asf': TripUpdates & VehiclePositions)",
        "alerts": "partial (Muoversi in Lombardia notices)",
        "gaps_and_reasons": (
            "Official CLV agency GTFS ZIP on tplcomoleccovarese.it is expired (Winter 2025-2026). "
            "Current ASF GTFS/GTFS-RT is served via BusOne and requires TPL_LOMBARDIA_ENABLE_BUSONE=1 "
            "(personal/non-commercial/NGO use)."
        ),
    },
    {
        "bacino": "Como, Lecco, Varese",
        "operator": "Autolinee Varesine / CTPI & Castano Turismo (Varese)",
        "intermodal_planner": "supported (Muoversi in Lombardia /planner/api)",
        "static_gtfs": "supported (official feed 'varesine', ctpi.it -> varesine.it)",
        "realtime": "unavailable (no public real-time API)",
        "alerts": "partial (Muoversi in Lombardia notices)",
        "gaps_and_reasons": "No public real-time vehicle/arrival feed.",
    },
    {
        "bacino": "Como, Lecco, Varese",
        "operator": "Linee Lecco, Arriva Lecco / Addabus, FNMA, AMSC (Gallarate), SACO",
        "intermodal_planner": "supported (Muoversi in Lombardia /planner/api stops, timetables, routing)",
        "static_gtfs": (
            "unavailable (BusOne 'arriva' contains no Lecco stops — Cremona/Brescia only with minimal Bergamo; "
            "CLV agency ZIPs expired)"
        ),
        "realtime": (
            "unavailable (BusOne 'arriva' does not cover Lecco; none public for "
            "Linee Lecco/Arriva Lecco/FNMA/AMSC (Gallarate)/SACO)"
        ),
        "alerts": "partial (Muoversi in Lombardia notices)",
        "gaps_and_reasons": (
            "BusOne 'arriva' GTFS/GTFS-RT predominantly covers Cremona and Brescia (with minimal Bergamo and 0 Lecco "
            "stops). All 8 GTFS ZIPs on tplcomoleccovarese.it are expired Winter 2025-2026 snapshots (max dates "
            "Jan-Aug 2026). Updated static schedules exist on CCISS NAP as NeTEx Level 1 XML; use Muoversi in "
            "Lombardia /planner/api for Lecco stops, timetables, and routing."
        ),
    },
    # 5. Bacino di Cremona e Mantova
    {
        "bacino": "Cremona, Mantova",
        "operator": "APAM Mantova",
        "intermodal_planner": "supported (Muoversi in Lombardia /planner/api stops, timetables, routing)",
        "static_gtfs": "unavailable (CCISS NAP NeTEx Level 1 XML only)",
        "realtime": "supported (native APAM Mantova stop search & live incoming bus countdowns)",
        "alerts": "partial (Muoversi in Lombardia notices)",
        "gaps_and_reasons": "Static schedules are published only as NeTEx Level 1 XML on CCISS NAP (no GTFS ZIP).",
    },
    {
        "bacino": "Cremona, Mantova",
        "operator": "Arriva Italia / KM Cremona & Autoguidovie (Cremona, Crema)",
        "intermodal_planner": "supported (Muoversi in Lombardia /planner/api)",
        "static_gtfs": (
            "supported via BusOne ('arriva' upstream commercial allowed with attribution, server hardcodes "
            "X-BusOne-Use: personal; 'autoguidovie' personal/non-commercial)"
        ),
        "realtime": (
            "supported via BusOne GTFS-RT ('arriva' predominantly Brescia/Garda/Cremona, "
            "minimal Bergamo SAB & 'autoguidovie')"
        ),
        "alerts": "supported (Autoguidovie Cremona & Crema RSS feeds + Muoversi notices)",
        "gaps_and_reasons": (
            "Requires TPL_LOMBARDIA_ENABLE_BUSONE=1 for static GTFS and GTFS-RT "
            "(TPL_LOMBARDIA_ENABLE_BUSONE=0 globally disables all BusOne feeds including arriva and italo; "
            "this server hardcodes X-BusOne-Use: personal)."
        ),
    },
    # 6. Bacino di Sondrio
    {
        "bacino": "Sondrio",
        "operator": "STPS Sondrio & Automobilistica Perego",
        "intermodal_planner": "supported (Muoversi in Lombardia /planner/api stops, timetables, routing)",
        "static_gtfs": "unavailable (CCISS NAP NeTEx Level 1 XML only)",
        "realtime": "unavailable (no public real-time API)",
        "alerts": "partial (Muoversi in Lombardia notices)",
        "gaps_and_reasons": (
            "No public GTFS ZIP or real-time API; static schedules exist only as NeTEx Level 1 XML on CCISS NAP."
        ),
    },
    # 7. Regional & National Rail
    {
        "bacino": "Regionale Lombardia (Ferroviario)",
        "operator": "Trenord, TILO & FerrovieNord (S1-S13, RE, R, Malpensa Express, Brescia-Iseo-Edolo)",
        "intermodal_planner": "supported (Muoversi in Lombardia /planner/api + LeFrecce BFF schedules & fares)",
        "static_gtfs": "supported (official feed 'trenord', CC BY 4.0, dati.lombardia.it)",
        "realtime": "supported (ViaggiaTreno live boards & train tracking across RFI + FNM; Trenord 42 direttrici)",
        "alerts": "supported (Trenord direttrici status/severity/news + Muoversi notices)",
        "gaps_and_reasons": (
            "Trenord E015 GTFS-RT v2.0 requires E015 registration and trenord.it /mia/bff/train is AES-encrypted; "
            "ViaggiaTreno natively covers all Trenord & FerrovieNord trains in plain JSON without auth, though "
            "viaggiatreno.it occasionally returns Akamai HTTP 403 / rate-limiting on cloud or automated IPs "
            "(search_rail_stations automatically degrades to Trenord /store-api/stations, while native "
            "alternatives plan_rail_trip, get_trenord_direttrici, and gtfs_stop_ephemeris('trenord') are unaffected)."
        ),
    },
    {
        "bacino": "Regionale e Nazionale (Ferroviario)",
        "operator": "Trenitalia (Frecciarossa, InterCity, EuroCity, Regionali)",
        "intermodal_planner": "supported (LeFrecce BFF itineraries & fares + Muoversi in Lombardia)",
        "static_gtfs": "supported via BusOne ('trenitalia', personal/non-commercial)",
        "realtime": "supported (ViaggiaTreno live station boards & train tracking)",
        "alerts": "partial (ViaggiaTreno train notices + Muoversi)",
        "gaps_and_reasons": (
            "Static GTFS via BusOne requires TPL_LOMBARDIA_ENABLE_BUSONE=1 (personal/non-commercial/NGO); "
            "live tracking and LeFrecce trip planning work natively without BusOne. Note that viaggiatreno.it "
            "occasionally returns Akamai HTTP 403 / rate-limiting on cloud or automated IPs "
            "(search_rail_stations automatically degrades to Trenord /store-api/stations, while "
            "plan_rail_trip via LeFrecce and gtfs_stop_ephemeris('trenitalia') when BusOne is enabled are unaffected)."
        ),
    },
    {
        "bacino": "Nazionale (Alta Velocità)",
        "operator": "Italo NTV (High-Speed Rail)",
        "intermodal_planner": "unavailable (not in LeFrecce BFF or Muoversi)",
        "static_gtfs": (
            "supported via BusOne ('italo', extended route_type=101; upstream commercial allowed with "
            "attribution, server hardcodes X-BusOne-Use: personal)"
        ),
        "realtime": "unavailable (not exposed on ViaggiaTreno)",
        "alerts": "unavailable (no public no-auth alerts API)",
        "gaps_and_reasons": (
            "Not included in RFI ViaggiaTreno or LeFrecce; static schedules via BusOne ('italo') require "
            "TPL_LOMBARDIA_ENABLE_BUSONE=1 (TPL_LOMBARDIA_ENABLE_BUSONE=0 globally disables all BusOne feeds "
            "including arriva and italo; this server hardcodes X-BusOne-Use: personal)."
        ),
    },
    # 8. Lake Ferries
    {
        "bacino": "Laghi Lombardi (Navigazione)",
        "operator": "Navigazione Laghi (Como, Maggiore, Garda) & Navigazione Lago d'Iseo",
        "intermodal_planner": "supported (Muoversi in Lombardia /planner/api mode 'ferry'/'5')",
        "static_gtfs": "unavailable (no public GTFS; Lago d'Iseo & Lago Maggiore NeTEx only on CCISS NAP)",
        "realtime": "unavailable (no public vessel GPS or real-time arrival API)",
        "alerts": "supported (Navigazione Laghi WP REST JSON /wp-json/wp/v2/avvisi for Como, Maggiore, Garda)",
        "gaps_and_reasons": (
            "No live vessel tracking API exists. Lago di Como and Lago di Garda timetables are web/PDF only "
            "on navigazionelaghi.it (no GTFS or NeTEx feed)."
        ),
    },
    # 9. Funiculars, Cable Cars & Micromobility
    {
        "bacino": "Milano & Area Alpina / Prealpina (Funicolari, Funivie, Micromobilità)",
        "operator": "BikeMi Milano, Funicolari (Como-Brunate, Varese Sacro Monte, Bergamo), MeLA & Funivie",
        "intermodal_planner": "partial (Muoversi in Lombardia /planner/api mode 'cableway'/'6' where integrated)",
        "static_gtfs": "unavailable (no open GTFS; Bergamo funiculars are in ATB CCISS NAP NeTEx)",
        "realtime": "partial (BikeMi Milano live GBFS v2.3 bikes/e-bikes/docks; no live API for funiculars/cableways)",
        "alerts": "partial (Muoversi in Lombardia notices)",
        "gaps_and_reasons": (
            "Como-Brunate, Varese Sacro Monte, ATM MeLA San Raffaele, and Alpine cable cars (Piani d'Erna, "
            "Argegno-Pigra) have no open no-auth GTFS or real-time API."
        ),
    },
]


def get_operator_coverage() -> list[dict[str, Any]]:
    """Return a shallow-copied list of operator coverage rows so callers cannot mutate module state."""
    return [dict(row) for row in OPERATOR_COVERAGE]


__all__ = [
    "BUSONE_CLIENT_HEADER",
    "BUSONE_RT_FEEDS",
    "BUSONE_USE_HEADER",
    "DEFAULT_USER_AGENT",
    "GTFS_FEEDS",
    "OPERATOR_COVERAGE",
    "ROME_TZ",
    "BusOneRtFeedSpec",
    "Config",
    "GtfsFeedSpec",
    "get_operator_coverage",
]
