import json
from dataclasses import replace
from pathlib import Path

import pytest

from ifarm_datashare.audit import Auditor
from ifarm_datashare.consumer import process_payload
from ifarm_datashare.models import DatashareEvent
from ifarm_datashare.populate import EventPopulator
from ifarm_datashare.registry import RegistryUnavailable, farmer_identity_issue, parse_registry_config
from ifarm_datashare.store import EventStore

FAN = "1234568948465649"
COMPLETE = [{"farmer_id": "FR-0000000001", "fayda_fan_id": FAN}]


def _payload(lookup_rows, event_id="evt-1", moment="completed"):
    return {
        "schema": "ifarm.datashare.farm-management.v1",
        "share_id": "harvesting",
        "moment": moment,
        "event_id": event_id,
        "record_id": "rec-1",
        "record_version": 1,
        "record_code": "ACT-1",
        "record": {
            "crop_farmer_lookup": lookup_rows,
            "cs_common_intake_season": [{"crop_year": "2026"}],
            "cs_harvest_details": [{"land_id": "PLT-1", "commodity": "Tef"}],
        },
    }


class Partner:
    """The Partner API with the HTTP call replaced."""

    def __init__(self, fail_times=0, **config):
        self.config = parse_registry_config({"enabled": True, **config}, fallback_timeout=1)
        self.calls = 0
        self.fail_times = fail_times
        self.sent = []

    def is_complete(self, event):
        return event.moment == "completed"

    def send(self, event):
        self.calls += 1
        if self.calls <= self.fail_times:
            raise RegistryUnavailable("registry down")
        self.sent.append(event)
        return f"track-{self.calls}"


def _populator(tmp_path: Path, partner, **kwargs) -> EventPopulator:
    return EventPopulator(
        approval_directory=tmp_path / "approval_queue",
        direct_directory=tmp_path / "direct_applied",
        partner_api=partner,
        **kwargs,
    )


@pytest.mark.parametrize(
    "rows, issue",
    [
        (COMPLETE, None),
        ([{"farmer_id": None, "fayda_fan_id": FAN}], None),
        ([{"farmer_id": "  ", "fayda_id": FAN}], None),
        ([{"farmer_id": "FR-0000000001", "fayda_fan_id": None}], None),
        ([{"farmer_id": None, "fayda_fan_id": None}], "farmer_id_missing"),
        ([{"farmer_id": " ", "fayda_fan_id": " "}], "farmer_id_missing"),
        ([], "farmer_lookup_missing"),
        (None, "farmer_lookup_missing"),
    ],
)
def test_farmer_identity_issue(rows, issue):
    assert farmer_identity_issue(DatashareEvent.from_dict(_payload(rows))) == issue


def test_activity_with_only_a_fayda_id_is_sent(tmp_path: Path):
    partner = Partner()
    result = _populator(tmp_path, partner).populate(
        DatashareEvent.from_dict(_payload([{"farmer_id": None, "fayda_fan_id": FAN}])), require_approval=False
    )
    assert result.mode == "direct" and partner.calls == 1


def test_farmer_without_any_id_is_held_without_calling_the_registry(tmp_path: Path):
    partner = Partner()
    populator = _populator(tmp_path, partner)
    event = DatashareEvent.from_dict(_payload([{"farmer_id": None, "fayda_fan_id": None}]))

    result = populator.populate(event, require_approval=False)

    assert result.mode == "held" and result.created
    assert partner.calls == 0
    assert result.path == tmp_path / "approval_queue" / "harvesting" / "evt-1.json"
    assert json.loads(result.path.read_text(encoding="utf-8"))["hold_reason"] == "farmer_id_missing"
    assert not (tmp_path / "direct_applied" / "harvesting" / "evt-1.json").exists()
    assert populator.populate(event, require_approval=False).created is False


def test_applied_file_written_only_after_a_successful_send(tmp_path: Path):
    result = _populator(tmp_path, Partner()).populate(
        DatashareEvent.from_dict(_payload(COMPLETE)), require_approval=False
    )
    assert result.mode == "direct" and result.created
    assert json.loads(result.path.read_text(encoding="utf-8"))["tracking_id"] == "track-1"


def test_failed_send_is_retried_on_redelivery(tmp_path: Path):
    store = EventStore(tmp_path / "events")
    partner = Partner(fail_times=1)
    populator = _populator(tmp_path, partner)
    payload = _payload(COMPLETE)

    with pytest.raises(RegistryUnavailable):
        process_payload(store, payload, populator=populator, require_approval=False)
    assert not (tmp_path / "direct_applied" / "harvesting" / "evt-1.json").exists()

    assert process_payload(store, payload, populator=populator, require_approval=False) is False
    assert partner.calls == 2
    assert (tmp_path / "direct_applied" / "harvesting" / "evt-1.json").is_file()

    process_payload(store, payload, populator=populator, require_approval=False)
    assert partner.calls == 2


def test_replayed_held_event_is_sent_and_hold_note_removed(tmp_path: Path):
    held = _populator(tmp_path, Partner()).populate(
        DatashareEvent.from_dict(_payload([{"farmer_id": None}])), require_approval=False).path
    assert held.is_file()

    supplied = DatashareEvent.from_dict(_payload(COMPLETE, event_id="evt-2"))
    supplied = DatashareEvent.from_dict({**supplied.raw, "record_version": 2})
    result = _populator(tmp_path, Partner()).populate(supplied, require_approval=False)
    assert result.mode == "direct" and result.created
    assert not held.exists()


def test_approval_mode_file_is_never_removed(tmp_path: Path):
    event = DatashareEvent.from_dict(_payload(COMPLETE))
    queued = _populator(tmp_path, Partner()).populate(event, require_approval=True).path

    _populator(tmp_path, Partner()).populate(event, require_approval=False)
    assert queued.is_file()


def test_codes_and_kebeles_are_translated_before_sending(tmp_path: Path):
    table = tmp_path / "kebele.csv"
    table.write_text("old_code,kebele,woreda,zone,region,legacy_woreda,legacy_zone,legacy_region\n"
                     "100109888001,100109888001,100109,ET1001,ET10,ET070110,ET0701,ET07\n", encoding="utf-8")
    partner = Partner(value_maps={"commodity": {"Tef": "teff"}})
    partner.config = replace(partner.config, kebele_codes=str(table))
    payload = _payload(COMPLETE)
    payload["record"]["cs_harvest_details"][0].update(kebele="100109888001", woreda="ET070110")

    _populator(tmp_path, partner).populate(DatashareEvent.from_dict(payload), require_approval=False)

    row = partner.sent[0].record["cs_harvest_details"][0]
    assert (row["kebele"], row["woreda"], row["commodity"]) == ("100109888001", "100109", "teff")


def test_audit_notes_what_was_received_translated_and_sent(tmp_path: Path):
    partner = Partner(value_maps={"commodity": {"Tef": "teff"}})
    _populator(tmp_path, partner, auditor=Auditor(tmp_path / "audit")).populate(
        DatashareEvent.from_dict(_payload(COMPLETE)), require_approval=False)

    [report] = [json.loads(line) for path in (tmp_path / "audit").glob("*.jsonl")
                for line in path.read_text(encoding="utf-8").splitlines()]
    assert (report["outcome"], report["tracking_id"]) == ("sent", "track-1")
    assert report["sections"]["cs_harvest_details"]["translated"] == [
        {"field": "commodity", "from": "Tef", "to": "teff"}]
