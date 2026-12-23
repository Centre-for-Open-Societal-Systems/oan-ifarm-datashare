"""Which registry intake belongs to which iFarm activity, and its latest version applied."""
from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from pathlib import Path

from .models import DatashareEvent


@dataclass(frozen=True)
class RecordState:
    record_version: int | None
    event_id: str
    state: str  # "held", "sending", "sent" or "deleted"; "draft" and "final" from the removed staff route
    submission_id: str | None = None
    root_id: str | None = None
    farmer_included: bool = False
    optional_sections: list[str] = field(default_factory=list)  # the ones we filled
    completed: bool = False  # iFarm has reported the activity complete
    tracking_id: str | None = None  # the Partner API's receipt

    def supersedes(self, event: DatashareEvent) -> bool:
        """True when the event is older than what was already applied."""
        if event.record_version is None or self.record_version is None:
            return False
        if event.record_version < self.record_version:
            return True
        # Nothing of the same version may bring a deleted activity back.
        return (
            self.state == "deleted"
            and event.record_version == self.record_version
            and event.event_id != self.event_id
        )


class RecordLedger:
    """One file per activity. An unreadable file raises: guessing would duplicate intakes."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory

    def load(self, event: DatashareEvent) -> RecordState | None:
        if not event.record_id:
            return None
        path = self._path_for(event)
        if not path.is_file():
            return None
        return RecordState(**json.loads(path.read_text(encoding="utf-8")))

    def save(self, event: DatashareEvent, state: RecordState) -> None:
        if not event.record_id:
            return
        path = self._path_for(event)
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_suffix(".tmp")
        temporary.write_text(json.dumps(asdict(state), indent=2) + "\n", encoding="utf-8")
        temporary.replace(path)

    def _path_for(self, event: DatashareEvent) -> Path:
        return self.directory / _safe_name(event.share_id) / f"{_safe_name(str(event.record_id))}.json"


def _safe_name(value: str) -> str:
    return "".join(ch if ch.isalnum() or ch in "-._" else "_" for ch in value)
