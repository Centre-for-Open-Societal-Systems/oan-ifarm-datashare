import pytest

from ifarm_datashare.models import DatashareEvent


def test_from_dict_accepts_valid_envelope():
    event = DatashareEvent.from_dict(
        {
            "schema": "ifarm.datashare.farm-management.v1",
            "share_id": "harvesting",
            "moment": "completed",
            "event_id": "evt-1",
            "record_version": "3",
            "record": {"cs_harvest_details": []},
        }
    )
    assert event.share_id == "harvesting"
    assert event.record_version == 3


def test_from_dict_rejects_missing_fields():
    with pytest.raises(ValueError, match="missing required fields"):
        DatashareEvent.from_dict({"share_id": "planning"})
