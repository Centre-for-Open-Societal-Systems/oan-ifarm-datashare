"""What is sent for an activity: its sections, its numbers, its codes."""
import json
import logging
from pathlib import Path

import pytest

from ifarm_datashare.locking import StateBusy, exclusive
from ifarm_datashare.models import DatashareEvent
from ifarm_datashare.records import RecordLedger
from ifarm_datashare.registry import _exact_number, build_section_payloads, parse_registry_config
from ifarm_datashare.values import apply_value_maps, fill_production_season


def _event(share_id="sowing", moment="completed", **record):
    return DatashareEvent.from_dict(
        {"schema": "s", "share_id": share_id, "moment": moment, "event_id": "e", "record": record})


def test_planning_sections_and_fayda_id_alias():
    event = _event("planning", "planned",
                   crop_farmer_lookup=[{"farmer_id": "FR-1", "fayda_fan_id": "1234567890123456"}],
                   cs_intake_season=[{"crop_year": "2026"}], cs_planning_details=[{"land_id": "PLT-1"}])
    sections = build_section_payloads(event)
    assert [name for name, _ in sections] == ["crop_farmer_lookup", "cs_intake_season", "cs_planning_details"]
    assert dict(sections)["crop_farmer_lookup"][0]["fayda_id"] == "1234567890123456"


def test_harvesting_uses_the_common_season():
    event = _event("harvesting", crop_farmer_lookup=[{"farmer_id": "FR-1"}],
                   cs_common_intake_season=[{"crop_year": "2026"}], cs_harvest_details=[{"qty_harvested": 10}])
    assert [n for n, _ in build_section_payloads(event)] == [
        "crop_farmer_lookup", "cs_common_intake_season", "cs_harvest_details"]


def test_infestation_row_with_only_context_is_not_sent():
    event = _event(cs_sowing_details=[{"land_id": "P1"}], cs_infestation_details=[
        {"land_id": "P1", "commodity": "teff", "cluster_name": None, "pest_name": None}])
    assert [n for n, _ in build_section_payloads(event)] == ["cs_sowing_details"]


@pytest.mark.parametrize("share, key", [
    ("planning", "cs_cluster_details"), ("cultivation", "cs_cultivation_cluster_details")])
def test_cluster_section_sent_only_when_the_plot_is_in_a_cluster(share, key):
    def names(cluster_name):
        event = _event(share, "planned", **{key: [{"cluster_name": cluster_name, "season": "Meher"}]})
        return [name for name, _ in build_section_payloads(event)]

    assert names("FPC one") == [key] and names(None) == []


@pytest.mark.parametrize("date, kept", [
    ("2025-01-10", False), ("2026-07-01", True), ("2027-01-01", False),
    ("2026-11-30T18:00:00+03:00", True), ("2026-06-15T00:00:00Z", True),
    ("10/01/2025", True),  # not ISO: sent as received, the registry judges it
])
def test_formation_date_outside_the_season_is_left_out(date, kept):
    event = _event("planning", "planned", cs_cluster_details=[
        {"cluster_name": "FPC", "establishing_date": date, "start_gc": "2026-06-15", "end_gc": "2026-11-30"}])
    (_, rows), = build_section_payloads(event)
    assert ("establishing_date" in rows[0]) is kept


def test_production_season_taken_from_the_details_when_iFarm_sends_none():
    event = _event(cs_common_intake_season=[{"crop_year": "2026"}], cs_sowing_details=[{"season": "Meher"}])
    assert fill_production_season(event).record["cs_common_intake_season"][0]["production_season"] == "Meher"
    given = _event(cs_common_intake_season=[{"production_season": "SEASON_BELG"}],
                   cs_sowing_details=[{"season": "Meher"}])
    assert fill_production_season(given) is given


def test_value_maps_translate_case_insensitively_and_item_by_item():
    cfg = parse_registry_config({"value_maps": {
        "fertilizer_type": {"Urea": "UREA"}, "commodity": {"tef": "6"},
        "production_season": {"Meher": "Meher"}, "cluster_status": {"approved": "CLUSTERED"}}}, fallback_timeout=1)
    event = _event("harvesting", cs_common_intake_season=[{"crop_year": "2026", "production_season": "meher"}],
                   cs_harvest_details=[{"commodity": "Tef", "fertilizer_type": "Urea", "cluster_status": ["approved"]}])
    event, changes = apply_value_maps(event, cfg.value_maps)
    row = event.record["cs_harvest_details"][0]
    assert row["commodity"] == "6" and row["fertilizer_type"] == "UREA" and row["cluster_status"] == ["CLUSTERED"]
    assert event.record["cs_common_intake_season"][0]["production_season"] == "Meher"
    assert {c.field for c in changes} == {"commodity", "fertilizer_type", "cluster_status", "production_season"}


def test_decimal_numbers_are_sent_as_exact_text():
    assert _exact_number(1.4) == "1.4" and _exact_number(0.1) == "0.1" and _exact_number([2.5]) == ["2.5"]
    assert _exact_number(3) == 3 and _exact_number(True) is True and _exact_number("x") == "x"


def test_partner_is_the_default_and_only_route():
    assert parse_registry_config({}, fallback_timeout=1).enabled is False
    parse_registry_config({"route": "partner"}, fallback_timeout=1)
    with pytest.raises(ValueError, match="iFarm is one partner"):
        parse_registry_config({"route": "staff"}, fallback_timeout=1)


def test_staff_route_settings_left_in_a_config_are_reported(caplog):
    with caplog.at_level(logging.WARNING):
        parse_registry_config({"base_url": "http://staff", "form_mapping": {"sowing": {}}}, fallback_timeout=1)
    assert "registry_api.base_url, registry_api.form_mapping belong to the removed staff API route" in caplog.text


def test_state_written_without_section_list_still_loads(tmp_path: Path):
    event = DatashareEvent.from_dict({"schema": "s", "share_id": "sowing", "moment": "completed",
                                      "event_id": "e", "record_id": "rec-1", "record": {}})
    path = tmp_path / "sowing" / "rec-1.json"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"record_version": 1, "event_id": "e", "state": "draft"}), encoding="utf-8")
    assert RecordLedger(tmp_path).load(event).optional_sections == []


def test_lock_can_be_taken_again_after_release(tmp_path: Path):
    for _ in range(2):
        with exclusive(tmp_path / ".lock"):
            pass


def test_lock_wait_ends_with_a_try_later_error(tmp_path: Path):
    with exclusive(tmp_path / ".lock"):
        with pytest.raises(StateBusy):
            with exclusive(tmp_path / ".lock", wait_seconds=0.3):
                pass
