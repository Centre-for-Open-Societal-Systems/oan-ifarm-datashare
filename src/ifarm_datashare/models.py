from __future__ import annotations

from dataclasses import dataclass
from typing import Any


REQUIRED_ENVELOPE_FIELDS = (
    "schema",
    "share_id",
    "moment",
    "event_id",
    "record",
)


@dataclass(frozen=True)
class DatashareEvent:
    """One iFarm datashare message (envelope + intake body)."""

    schema: str
    share_id: str
    moment: str
    event_id: str
    record: dict[str, Any]
    share: str | None = None
    record_id: str | None = None
    record_code: str | None = None
    record_version: int | None = None
    occurred_at: str | None = None
    raw: dict[str, Any] | None = None

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> DatashareEvent:
        missing = [name for name in REQUIRED_ENVELOPE_FIELDS if name not in payload]
        if missing:
            raise ValueError(f"missing required fields: {', '.join(missing)}")

        record = payload["record"]
        if not isinstance(record, dict):
            raise ValueError("record must be a JSON object")

        version = payload.get("record_version")
        if version is not None and not isinstance(version, int):
            try:
                version = int(version)
            except (TypeError, ValueError) as exc:
                raise ValueError("record_version must be an integer") from exc

        return cls(
            schema=str(payload["schema"]),
            share_id=str(payload["share_id"]),
            moment=str(payload["moment"]),
            event_id=str(payload["event_id"]),
            record=record,
            share=_optional_str(payload.get("share")),
            record_id=_optional_str(payload.get("record_id")),
            record_code=_optional_str(payload.get("record_code")),
            record_version=version,
            occurred_at=_optional_str(payload.get("occurred_at")),
            raw=payload,
        )


def _optional_str(value: Any) -> str | None:
    if value is None:
        return None
    return str(value)
