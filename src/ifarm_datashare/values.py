"""Translate iFarm values into the codes the Crop Sown forms store."""
from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Any

from .models import DatashareEvent


@dataclass(frozen=True)
class Translation:
    section: str
    row: int
    field: str
    original: Any
    value: Any


def fill_production_season(event: DatashareEvent) -> DatashareEvent:
    """iFarm\'s production season and details season are the same season (code and name)."""
    name = next(
        (
            row.get(field)
            for rows in event.record.values() if isinstance(rows, list)
            for row in rows if isinstance(row, dict)
            for field in ("season", "cluster_season") if row.get(field)
        ),
        None,
    )
    record = dict(event.record)
    changed = False
    for key in ("cs_intake_season", "cs_common_intake_season"):
        rows = record.get(key)
        if name and isinstance(rows, list):
            filled = [
                {**row, "production_season": name}
                if isinstance(row, dict) and not row.get("production_season") else row
                for row in rows
            ]
            changed = changed or filled != rows
            record[key] = filled
    return replace(event, record=record) if changed else event


def apply_value_maps(
    event: DatashareEvent, value_maps: dict[str, dict[str, Any]]
) -> tuple[DatashareEvent, list[Translation]]:
    """The event with mapped values, and each change made."""
    if not value_maps:
        return event, []
    changes: list[Translation] = []
    record: dict[str, Any] = {}
    for section, rows in event.record.items():
        if not isinstance(rows, list):
            record[section] = rows
            continue
        new_rows = []
        for index, row in enumerate(rows):
            if not isinstance(row, dict):
                new_rows.append(row)
                continue
            out = dict(row)
            for name, mapping in value_maps.items():
                if name not in out or out[name] in (None, "", []):
                    continue
                mapped = _map(out[name], mapping)
                if mapped != out[name]:
                    changes.append(Translation(section, index, name, out[name], mapped))
                    out[name] = mapped
            new_rows.append(out)
        record[section] = new_rows
    return (replace(event, record=record) if changes else event), changes


def _map(value: Any, mapping: dict[str, Any]) -> Any:
    if isinstance(value, list):
        return [_map(item, mapping) for item in value]
    key = str(value).strip().lower()
    return mapping.get(key, value)
