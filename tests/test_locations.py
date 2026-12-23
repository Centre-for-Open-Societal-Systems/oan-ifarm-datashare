import csv
import json
import re
from pathlib import Path

from ifarm_datashare.locations import COLUMNS, KebeleCodes, build_table
from ifarm_datashare.models import DatashareEvent

ROOT = Path(__file__).resolve().parents[1]
# cropsown-regsitry's docker/db-seed pin: the kebele table must come from the data its locations come from.
DB_SEED_DATA_REF = "3a632bb1104badb22472ff78a07fc922e3ac6311"
# Pinned pack (openg2p-data #97) and the one before it, for the kebeles of the tests.
VALUES = [
    {"level_value_id": "ET01", "level_id": "l1", "parent_level_value_id": "ET"},
    {"level_value_id": "ET0102", "level_id": "l2", "parent_level_value_id": "ET01"},
    {"level_value_id": "10201", "level_id": "l3", "parent_level_value_id": "ET0102"},
    {"level_value_id": "10201101001", "level_id": "l4", "parent_level_value_id": "10201"},
    {"level_value_id": "ET10", "level_id": "l1", "parent_level_value_id": "ET"},
    {"level_value_id": "ET1001", "level_id": "l2", "parent_level_value_id": "ET10"},
    {"level_value_id": "100109", "level_id": "l3", "parent_level_value_id": "ET1001"},
    {"level_value_id": "100109888001", "level_id": "l4", "parent_level_value_id": "100109"},
    {"level_value_id": "01010496_pula_new", "level_id": "l4", "parent_level_value_id": "10201"},
]
LEGACY_VALUES = [
    {"level_value_id": "ET01", "level_id": "l1", "parent_level_value_id": "ET"},
    {"level_value_id": "ET0102", "level_id": "l2", "parent_level_value_id": "ET01"},
    {"level_value_id": "ET010201", "level_id": "l3", "parent_level_value_id": "ET0102"},
    {"level_value_id": "ET01020101", "level_id": "l4", "parent_level_value_id": "ET010201"},
    {"level_value_id": "ET07", "level_id": "l1", "parent_level_value_id": "ET"},
    {"level_value_id": "ET0701", "level_id": "l2", "parent_level_value_id": "ET07"},
    {"level_value_id": "ET070110", "level_id": "l3", "parent_level_value_id": "ET0701"},
    {"level_value_id": "ET07011004", "level_id": "l4", "parent_level_value_id": "ET070110"},
]
ID_MAP = ("source_id,pack_id,level,change\n"
          "kebele-ET010201101001,ET01020101,kebele,reminted\n"
          "kebele-ET100109888001,ET07011004,kebele,reminted\n"
          "woreda-ET010201,ET010201,woreda,none\n")
TABLE = build_table(ID_MAP, json.dumps(VALUES), json.dumps(LEGACY_VALUES))


def _codes(tmp_path):
    path = tmp_path / "kebele_codes.csv"
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(COLUMNS)
        writer.writerows(TABLE)
    return KebeleCodes.load(path)


def _event(**row):
    return DatashareEvent.from_dict({
        "schema": "s", "share_id": "sowing", "moment": "planned", "event_id": "e1",
        "record": {"cs_sowing_details": [row]},
    })


def _translate(tmp_path, **row):
    event, changes = _codes(tmp_path).translate(_event(**row))
    return event.record["cs_sowing_details"][0], changes


def test_the_table_holds_each_kebeles_gen1_place_and_its_legacy_place():
    assert TABLE == [
        ("010201101001", "10201101001", "10201", "ET0102", "ET01", "ET010201", "ET0102", "ET01"),
        ("100109888001", "100109888001", "100109", "ET1001", "ET10", "ET070110", "ET0701", "ET07"),
    ]


def test_a_legacy_pair_moves_the_whole_place_to_gen1(tmp_path, caplog):
    # The review case: the previous ODK media name kebele 010201101001 under woreda
    # ET010201; Gen1 puts kebele 10201101001 under woreda 10201.
    row, changes = _translate(tmp_path, kebele="010201101001", woreda="ET010201",
                              zone="ET0102", region="ET01")
    assert (row["kebele"], row["woreda"], row["zone"], row["region"]) == (
        "10201101001", "10201", "ET0102", "ET01")
    assert [(c.field, c.original, c.value) for c in changes] == [
        ("kebele", "010201101001", "10201101001"), ("woreda", "ET010201", "10201")]
    # A legacy place in another region and zone: all three move.
    row, _ = _translate(tmp_path, cluster_kebele="100109888001", cluster_woreda="ET070110",
                        cluster_zone="ET0701", cluster_region="ET07")
    assert (row["cluster_kebele"], row["cluster_woreda"], row["cluster_zone"], row["cluster_region"]) == (
        "100109888001", "100109", "ET1001", "ET10")
    assert caplog.text == ""


def test_gen1_codes_are_kept_and_only_the_padding_zero_dropped(tmp_path, caplog):
    row, changes = _translate(tmp_path, kebele="010201101001", woreda="10201", zone="ET0102")
    assert (row["kebele"], row["woreda"]) == ("10201101001", "10201")
    assert [c.field for c in changes] == ["kebele"]
    assert _translate(tmp_path, kebele="10201101001", woreda="10201", region="ET01")[1] == []
    assert caplog.text == ""


def test_without_a_woreda_the_kebele_is_still_translated(tmp_path):
    row, _ = _translate(tmp_path, kebele="10201101001", woreda=None)
    assert (row["kebele"], row["woreda"]) == ("10201101001", None)


def test_a_place_that_mixes_catalogues_or_names_another_is_kept_and_logged(tmp_path, caplog):
    for sent in (
        dict(kebele="010201101001", woreda="ET010201", zone="ET0103"),  # another zone
        dict(kebele="010201101001", woreda="ET010201", region="ET10"),  # another region
        dict(kebele="100109888001", woreda="10201"),  # another kebele's woreda
        dict(kebele="100109888001", woreda="100109", zone="ET0701"),  # Gen1 woreda, legacy zone
    ):
        row, changes = _translate(tmp_path, **sent)
        assert row == sent and changes == []
    assert "belongs_to_10201/ET0102/ET01_or_ET010201/ET0102/ET01_not_ET010201/ET0103/-" in caplog.text
    _translate(tmp_path, kebele="999999999999", woreda="10201")
    assert "unknown_code" in caplog.text


def test_pack_codes_names_and_empty_values_are_left_alone(tmp_path, caplog):
    for kebele in ("ET07011004", "Luke", "1234", "", None):
        assert _translate(tmp_path, kebele=kebele, woreda="10201")[1] == []
    assert caplog.text == ""


def test_a_pin_before_97_uses_the_id_maps_pack_ids():
    assert build_table(ID_MAP, json.dumps(LEGACY_VALUES)) == [
        ("010201101001", "ET01020101", "ET010201", "ET0102", "ET01", "", "", ""),
        ("100109888001", "ET07011004", "ET070110", "ET0701", "ET07", "", "", ""),
    ]


def test_image_pins_the_same_data_commit_as_db_seed():
    dockerfile = (ROOT / "Dockerfile").read_text(encoding="utf-8")
    assert re.search(r"^ARG OPENG2P_DATA_REF=(\w+)$", dockerfile, re.M).group(1) == DB_SEED_DATA_REF


def test_image_builds_the_table_with_the_pack_before_the_gen1_geography():
    dockerfile = (ROOT / "Dockerfile").read_text(encoding="utf-8")
    legacy = re.search(r"^ARG OPENG2P_LEGACY_DATA_REF=(\w+)$", dockerfile, re.M).group(1)
    assert legacy == "6fd66b59b792980e32121587c33252b9d43275d0"  # the db-seed pin before openg2p-data #97
    assert '--legacy-ref "${OPENG2P_LEGACY_DATA_REF}"' in dockerfile
