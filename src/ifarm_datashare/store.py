from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .models import DatashareEvent

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class StoreResult:
    event_id: str
    path: Path
    created: bool


class EventStore:
    """Append-only file store keyed by event_id (dedupe on disk)."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory
        self.directory.mkdir(parents=True, exist_ok=True)
        self._index_path = self.directory / "_event_ids.txt"
        self._seen = self._load_index()

    def _load_index(self) -> set[str]:
        if not self._index_path.is_file():
            return set()
        lines = self._index_path.read_text(encoding="utf-8").splitlines()
        return {line.strip() for line in lines if line.strip()}

    def has(self, event_id: str) -> bool:
        return event_id in self._seen

    def load(self, event_id: str) -> dict[str, Any] | None:
        """The stored message of an event, or None when it is not on disk."""
        for path in self.directory.glob(f"*/*__{_safe_name(event_id)}.json"):
            return json.loads(path.read_text(encoding="utf-8"))
        return None

    def save(self, event: DatashareEvent) -> StoreResult:
        if event.event_id in self._seen:
            path = self._path_for(event)
            logger.info(
                "duplicate skipped share_id=%s moment=%s event_id=%s",
                event.share_id,
                event.moment,
                event.event_id,
            )
            return StoreResult(event_id=event.event_id, path=path, created=False)

        path = self._path_for(event)
        path.parent.mkdir(parents=True, exist_ok=True)
        payload: dict[str, Any] = event.raw if event.raw is not None else {
            "schema": event.schema,
            "share_id": event.share_id,
            "share": event.share,
            "moment": event.moment,
            "event_id": event.event_id,
            "record_id": event.record_id,
            "record_code": event.record_code,
            "record_version": event.record_version,
            "occurred_at": event.occurred_at,
            "record": event.record,
        }
        path.write_text(
            json.dumps(payload, indent=2, ensure_ascii=False, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        with self._index_path.open("a", encoding="utf-8") as handle:
            handle.write(event.event_id + "\n")
        self._seen.add(event.event_id)
        logger.info(
            "stored share_id=%s moment=%s event_id=%s record_code=%s path=%s",
            event.share_id,
            event.moment,
            event.event_id,
            event.record_code,
            path,
        )
        return StoreResult(event_id=event.event_id, path=path, created=True)

    def _path_for(self, event: DatashareEvent) -> Path:
        safe_share = _safe_name(event.share_id)
        safe_moment = _safe_name(event.moment)
        safe_id = _safe_name(event.event_id)
        return self.directory / safe_share / f"{safe_moment}__{safe_id}.json"


def _safe_name(value: str) -> str:
    return "".join(ch if ch.isalnum() or ch in "-._" else "_" for ch in value)
