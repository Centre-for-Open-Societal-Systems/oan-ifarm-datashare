from pathlib import Path

from ifarm_datashare.models import DatashareEvent
from ifarm_datashare.store import EventStore


def _event(event_id: str = "evt-1") -> DatashareEvent:
    return DatashareEvent.from_dict(
        {
            "schema": "ifarm.datashare.farm-management.v1",
            "share_id": "planning",
            "moment": "planned",
            "event_id": event_id,
            "record_code": "ACT-1",
            "record": {"cs_planning_details": [{"land_id": "PLT-1"}]},
        }
    )


def test_store_writes_once_and_dedupes(tmp_path: Path):
    store = EventStore(tmp_path)
    first = store.save(_event())
    second = store.save(_event())

    assert first.created is True
    assert second.created is False
    assert first.path.is_file()
    assert first.path == second.path
    assert store.has("evt-1")


def test_store_survives_reload(tmp_path: Path):
    EventStore(tmp_path).save(_event("evt-reload"))
    reloaded = EventStore(tmp_path)
    assert reloaded.has("evt-reload")
    assert reloaded.save(_event("evt-reload")).created is False
