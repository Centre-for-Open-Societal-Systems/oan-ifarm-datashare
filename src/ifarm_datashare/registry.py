"""What is sent to Crop Sown: the registry settings, an activity's sections, and the registry's errors.

iFarm is one partner: every activity goes to the Partner API (partner_api.py), never to the staff API.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any
from urllib import error

from .models import DatashareEvent

DETAILS_BY_SHARE_ID = {
    "planning": "cs_planning_details",
    "cultivation": "cs_cultivation_details",
    "sowing": "cs_sowing_details",
    "harvesting": "cs_harvest_details",
}

SEASON_BY_SHARE_ID = {
    "planning": "cs_intake_season",
    "cultivation": "cs_common_intake_season",
    "sowing": "cs_common_intake_season",
    "harvesting": "cs_common_intake_season",
}

OPTIONAL_SECTIONS_BY_SHARE_ID = {
    "planning": ("cs_cluster_details",),
    "cultivation": ("cs_cultivation_cluster_details",),
    "sowing": ("cs_infestation_details",),
}

INFESTATION_CONTEXT_FIELDS = frozenset({"land_id", "cluster_name", "cluster_status", "commodity"})

FAYDA_KEYS = ("fayda_id", "fayda_fan_id", "fayda_fin")

# Settings of the staff API route, which is gone: a config that still has them is told so.
STAFF_ROUTE_SETTINGS = ("base_url", "bearer_token", "auth", "form_mapping", "finalize", "missing_farmer_id")

PAYLOAD_REFUSED_STATUSES = frozenset({400, 422})

logger = logging.getLogger(__name__)


def farmer_identity_issue(event: DatashareEvent) -> str | None:
    """Why the registry could not find this event's farmer, or None.

    A Fayda ID is enough: Crop Sown's iFarm enricher finds the Farmer ID from it."""
    rows = _as_rows(event.record.get("crop_farmer_lookup"))
    if not rows:
        return "farmer_lookup_missing"
    for row in rows:
        if not (_filled(row.get("farmer_id")) or any(_filled(row.get(key)) for key in FAYDA_KEYS)):
            return "farmer_id_missing"
    return None


def _exact_number(value: Any) -> Any:
    if isinstance(value, float):
        return repr(value)  # the shortest text that is exactly this value: 1.4 -> "1.4"
    if isinstance(value, list):
        return [_exact_number(item) for item in value]
    return value


def _value_maps(raw: Any) -> dict[str, dict[str, Any]]:
    if not raw:
        return {}
    if not isinstance(raw, dict) or not all(isinstance(v, dict) for v in raw.values()):
        raise ValueError("registry_api.value_maps must map a field name to {iFarm value: registry code}")
    return {str(k): {str(a).strip().lower(): b for a, b in v.items()} for k, v in raw.items()}


def _filled(value: Any) -> bool:
    return value is not None and str(value).strip() != ""


@dataclass(frozen=True)
class RegistryConfig:
    enabled: bool
    timeout_seconds: int
    value_maps: dict[str, dict[str, Any]] = field(default_factory=dict)
    kebele_codes: str | None = None


def parse_registry_config(raw: dict[str, Any], *, fallback_timeout: int) -> RegistryConfig:
    route = str(raw.get("route") or "partner").strip().lower()
    if route != "partner":
        raise ValueError(
            f"registry_api.route must be partner; got {raw.get('route')!r}. iFarm is one partner: "
            "it delivers through the Partner API only"
        )
    leftover = [name for name in STAFF_ROUTE_SETTINGS if raw.get(name) not in (None, "", {}, [])]
    if leftover:
        logger.warning("registry_api.%s belong to the removed staff API route and are ignored",
                       ", registry_api.".join(leftover))
    return RegistryConfig(
        enabled=bool(raw.get("enabled", False)),
        timeout_seconds=int(raw.get("timeout_seconds") or fallback_timeout),
        value_maps=_value_maps(raw.get("value_maps")),
        kebele_codes=str(raw.get("kebele_codes") or "").strip() or None,
    )


def build_section_payloads(event: DatashareEvent) -> list[tuple[str, list[dict[str, Any]]]]:
    details_key = DETAILS_BY_SHARE_ID.get(event.share_id)
    season_key = SEASON_BY_SHARE_ID.get(event.share_id)
    if not details_key or not season_key:
        raise ValueError(f"unsupported share_id for intake mapping: {event.share_id}")

    record = event.record
    ordered = [
        ("crop_farmer_lookup", _normalize_lookup_rows(_as_rows(record.get("crop_farmer_lookup")))),
        (season_key, _as_rows(record.get(season_key))),
        (details_key, _as_rows(record.get(details_key))),
    ]
    ordered += [
        (key, [_fit_season(event, row) for row in _as_rows(record.get(key)) if _says_something(key, row)])
        for key in OPTIONAL_SECTIONS_BY_SHARE_ID.get(event.share_id, ())
    ]
    return [(name, rows) for name, rows in ordered if rows]


def _says_something(section_name: str, row: dict[str, Any]) -> bool:
    """False for a cluster row without a cluster, or an infestation row without an infestation."""
    if section_name == "cs_infestation_details":
        return any(
            _filled(value) and value != [] for name, value in row.items()
            if name not in INFESTATION_CONTEXT_FIELDS
        )
    return _filled(row.get("cluster_name"))


def _fit_season(event: DatashareEvent, row: dict[str, Any]) -> dict[str, Any]:
    """Drop a formation date outside the season: the registry refuses the intake."""
    formed, start, end = (_as_date(row.get(k)) for k in ("establishing_date", "start_gc", "end_gc"))
    if formed is None or (start is None or formed >= start) and (end is None or formed <= end):
        # Unreadable dates are sent as received: the registry says what is wrong with them.
        return row
    logger.warning("establishing_date outside the season, not sent event_id=%s", event.event_id)
    return {name: value for name, value in row.items() if name != "establishing_date"}


def _as_date(value: Any) -> date | None:
    """An ISO date or date-time as a date; None when empty or not ISO."""
    text = str(value or "").strip()
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).date() if text else None
    except ValueError:
        return None


class RegistryApiError(RuntimeError):
    """The registry refused the message itself (HTTP 400 or 422)."""

    def __init__(self, path: str, status: int, code: str | None, message: str | None) -> None:
        super().__init__(f"{path} failed status={status} code={code} message={message}")
        self.path, self.status, self.code, self.message = path, status, code, message


class RegistryUnavailable(RuntimeError):
    """The registry could not be reached, or refused the partner, its key or the data model."""


def _error_text(exc: error.HTTPError) -> str:
    try:
        return exc.read().decode("utf-8", "replace")[:500]
    except Exception:
        return str(exc)


def _normalize_lookup_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Map iFarm Fayda aliases onto Crop Sown lookup field ``fayda_id``."""
    normalized: list[dict[str, Any]] = []
    for row in rows:
        out = dict(row)
        if not out.get("fayda_id"):
            for alias in ("fayda_fan_id", "fayda_fin"):
                value = out.get(alias)
                if value:
                    out["fayda_id"] = value
                    break
        normalized.append(out)
    return normalized


def _as_rows(value: Any) -> list[dict[str, Any]]:
    if value is None:
        return []
    if not isinstance(value, list):
        raise ValueError("section payload must be a list")
    rows: list[dict[str, Any]] = []
    for row in value:
        if not isinstance(row, dict):
            raise ValueError("section row must be an object")
        rows.append(row)
    return rows
