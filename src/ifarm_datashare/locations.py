"""Translate an iFarm location (kebele, woreda, zone, region) into the ETH-OAN pack's codes.

iFarm sends a kebele as its 12-digit code (030407888001; or 11 digits, without the
leading zero of regions 01-09) and the woreda, zone and region above it as codes of a
catalogue: the current pack's, or the previous one's.

Since openg2p-data #97 the pack carries Gen1's own geography: a kebele's code is iFarm's
code without the padding zero, and the woreda, zone and region above it are Gen1's. The
previous pack (the one before #97) put many kebeles under another woreda: 4,205 of its
19,535 kebeles have a different parent woreda in Gen1, and an old woreda can split
across several Gen1 woredas. So a woreda, zone or region is never translated on its own:
the kebele decides the whole place.

For each iFarm kebele the table holds its Gen1 place and, where the previous pack had it,
the legacy place there (a verified pair: the previous pack's own hierarchy, through its
migration/id_map.csv). A row is translated when every woreda, zone and region it sends
is empty or matches one of the two places, all from the same one; then the kebele and
each of those it sent move to the Gen1 place. A row that mixes the two, or names another
place, is kept as received and logged.
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import logging
from dataclasses import replace
from pathlib import Path
from typing import Any, NamedTuple
from urllib import request

from .models import DatashareEvent
from .values import Translation

logger = logging.getLogger(__name__)

PACK_URL = "https://raw.githubusercontent.com/Centre-for-Open-Societal-Systems/openg2p-data/{ref}/packs/ETH-OAN/"
LEVELS = ("woreda", "zone", "region")  # above the kebele, nearest first
PREFIXES = ("", "cluster_")  # the plot's place, and the cluster's
COLUMNS = ("old_code", "kebele", "woreda", "zone", "region", "legacy_woreda", "legacy_zone", "legacy_region")


class Place(NamedTuple):
    kebele: str
    woreda: str
    zone: str
    region: str

    def above(self) -> tuple[str, str, str]:
        return self.woreda, self.zone, self.region


class Entry(NamedTuple):
    current: Place
    legacy: Place | None  # the kebele's place in the previous pack, when it had one


class KebeleCodes:
    def __init__(self, table: dict[str, Entry]) -> None:
        self.table = table  # iFarm code (12 digits) -> its places

    @classmethod
    def load(cls, path: str | Path) -> "KebeleCodes":
        with Path(path).open(encoding="utf-8", newline="") as handle:
            table = {}
            for row in csv.DictReader(handle):
                legacy = tuple(row.get(f"legacy_{level}") or "" for level in LEVELS)
                table[row["old_code"]] = Entry(
                    Place(row["kebele"], row["woreda"], row["zone"], row["region"]),
                    Place(row["kebele"], *legacy) if any(legacy) else None,
                )
        if not table:
            raise ValueError(f"no kebele codes in {path}")
        return cls(table)

    def translate(self, event: DatashareEvent) -> tuple[DatashareEvent, list[Translation]]:
        """Other values, and a place that matches neither catalogue, stay as received."""
        changes: list[Translation] = []
        record: dict[str, Any] = {}
        for section, rows in event.record.items():
            if not isinstance(rows, list):
                record[section] = rows
                continue
            new_rows = []
            for index, row in enumerate(rows):
                if isinstance(row, dict):
                    row = dict(row)
                    for prefix in PREFIXES:
                        for field, code in self._place_for(event, prefix, row).items():
                            if code != row.get(field):
                                changes.append(Translation(section, index, field, row.get(field), code))
                                row[field] = code
                new_rows.append(row)
            record[section] = new_rows
        return (replace(event, record=record) if changes else event), changes

    def _place_for(self, event: DatashareEvent, prefix: str, row: dict[str, Any]) -> dict[str, str]:
        """The Gen1 code of the kebele and of each level the row sent; {} to leave the row."""
        old = str(row.get(prefix + "kebele") or "").strip()
        # 11 digits: iFarm drops the leading zero of regions 01-09.
        if not (old.isdigit() and len(old) in (11, 12)):
            return {}
        entry = self.table.get(old.zfill(12))
        sent = tuple(str(row.get(prefix + level) or "").strip() for level in LEVELS)
        if entry is None:
            reason = "unknown_code"
        else:
            for place in (entry.current, entry.legacy):
                if place is not None and _fits(sent, place.above()):
                    # Kebele always; woreda, zone, region only where the row named them.
                    found = {prefix + "kebele": entry.current.kebele}
                    for level, value, code in zip(LEVELS, sent, entry.current.above()):
                        if value and code:
                            found[prefix + level] = code
                    return found
            reason = "belongs_to_" + _describe(entry.current) + (
                "_or_" + _describe(entry.legacy) if entry.legacy else ""
            ) + "_not_" + "/".join(value or "-" for value in sent)
        logger.warning(
            "kebele not translated event_id=%s field=%s value=%s reason=%s",
            event.event_id, prefix + "kebele", old, reason,
        )
        return {}


def _fits(sent: tuple[str, ...], place: tuple[str, ...]) -> bool:
    """Every level the row names is that place's (a level the table does not know is not checked)."""
    return all(not value or not code or value == code for value, code in zip(sent, place))


def _describe(place: Place) -> str:
    return "/".join(code or "-" for code in place.above())


def _units(values_json: str) -> dict[str, dict[str, Any]]:
    return {unit["level_value_id"]: unit for unit in json.loads(values_json)}


def _place(units: dict[str, dict[str, Any]], kebele: str) -> Place | None:
    """The kebele and the woreda, zone and region above it, from the pack's parent links."""
    unit = units.get(kebele)
    if unit is None or unit.get("level_id") != "l4":
        return None
    chain = [kebele]
    for level in ("l3", "l2", "l1"):
        unit = units.get(unit.get("parent_level_value_id") or "")
        if unit is None or unit.get("level_id") != level:
            return None
        chain.append(unit["level_value_id"])
    return Place(*chain)


def build_table(id_map_csv: str, values_json: str, legacy_values_json: str | None = None) -> list[tuple[str, ...]]:
    """One row (COLUMNS) per iFarm kebele code the pack has a place for.

    values_json is the pack docker/db-seed pins. migration/id_map.csv maps each iFarm code
    to the kebele's id in the pack before #97; legacy_values_json is that pack, for the
    legacy woreda, zone and region. With a pin before #97 the id map's ids are the pack's
    own, and there is no legacy place.
    """
    units = _units(values_json)
    legacy_units = _units(legacy_values_json) if legacy_values_json else {}
    rows: dict[str, tuple[Place, Place | None]] = {}
    for row in csv.DictReader(io.StringIO(id_map_csv)):
        if row["level"] != "kebele":
            continue
        old = row["source_id"].removeprefix("kebele-ET")
        current = _place(units, row["pack_id"])  # a pin before #97
        legacy = None
        if current is None:  # #97 and later: the Gen1 code is iFarm's, without the padding zero
            current = _place(units, old[1:] if old.startswith("0") else old)
            legacy = _place(legacy_units, row["pack_id"])
        if current is not None:
            same = legacy is not None and legacy.above() == current.above()
            rows[old] = (current, None if same else legacy)
    # Gen1 kebeles iFarm may send that the id map does not list.
    for code, unit in units.items():
        if unit.get("level_id") == "l4" and code.isdigit() and len(code) in (11, 12):
            place = _place(units, code)
            if place is not None:
                rows.setdefault(code.zfill(12), (place, None))
    return [
        (old, *current, *(legacy.above() if legacy else ("", "", "")))
        for old, (current, legacy) in sorted(rows.items())
    ]


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Write the kebele code table from the ETH-OAN pack")
    parser.add_argument("output", type=Path)
    parser.add_argument("--ref", required=True, help="openg2p-data commit, the one docker/db-seed pins")
    parser.add_argument("--legacy-ref", help="openg2p-data commit of the geography iFarm's older codes name "
                                             "(the pack before #97)")
    args = parser.parse_args(argv)

    def fetch(ref: str, name: str) -> str:
        with request.urlopen(PACK_URL.format(ref=ref) + name, timeout=120) as response:
            return response.read().decode("utf-8-sig")

    legacy = fetch(args.legacy_ref, "values.json") if args.legacy_ref else None
    rows = build_table(fetch(args.ref, "migration/id_map.csv"), fetch(args.ref, "values.json"), legacy)
    if not rows:
        raise SystemExit("the pack has no kebele codes")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(COLUMNS)
        writer.writerows(rows)
    legacy_count = sum(1 for row in rows if row[5])
    print(f"{len(rows)} kebele codes written to {args.output}, {legacy_count} with a legacy place")


if __name__ == "__main__":
    main()
