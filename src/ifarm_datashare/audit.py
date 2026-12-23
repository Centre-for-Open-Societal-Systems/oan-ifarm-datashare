"""What iFarm sent and what was sent on to Crop Sown, per event."""
from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .models import DatashareEvent
from .values import Translation

logger = logging.getLogger(__name__)


class Auditor:
    def __init__(self, directory: Path) -> None:
        self.directory = directory

    def record(
        self,
        received: DatashareEvent,
        sent: DatashareEvent,
        *,
        outcome: str,
        reason: str | None = None,
        translations: list[Translation] | None = None,
        tracking_id: str | None = None,
    ) -> dict[str, Any] | None:
        try:
            report = self._report(received, outcome, reason, translations or [], tracking_id)
            self._write(report)
            logger.info("audit %s", summary_line(report))
            return report
        except Exception as exc:  # the audit must never stop processing
            logger.warning("audit skipped event_id=%s: %s", received.event_id, exc)
            return None

    def _report(self, received, outcome, reason, translations, tracking_id):
        report: dict[str, Any] = {
            "at": datetime.now(timezone.utc).isoformat(),
            "event_id": received.event_id,
            "share_id": received.share_id,
            "moment": received.moment,
            "record_code": received.record_code,
            "outcome": outcome,
            "reason": reason,
            "tracking_id": tracking_id,
        }
        by_section: dict[str, Any] = {}
        for key, rows in received.record.items():
            if not isinstance(rows, list):
                continue
            by_section[key] = {
                "rows": len(rows),
                "received": sorted({f for r in rows if isinstance(r, dict) for f, v in r.items() if _filled(v)}),
                "sent_empty": sorted({f for r in rows if isinstance(r, dict) for f, v in r.items() if not _filled(v)}),
                "translated": [
                    {"field": t.field, "from": t.original, "to": t.value} for t in translations if t.section == key
                ],
            }
        report["sections"] = by_section
        report["totals"] = {
            "received": sum(len(s["received"]) for s in by_section.values()),
            "translated": sum(len(s["translated"]) for s in by_section.values()),
        }
        return report

    def _write(self, report: dict[str, Any]) -> None:
        self.directory.mkdir(parents=True, exist_ok=True)
        path = self.directory / f"{report['at'][:10]}.jsonl"
        with path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(report, ensure_ascii=False, default=str) + "\n")


def _filled(value: Any) -> bool:
    return value is not None and value != "" and value != []


def summary_line(report: dict[str, Any]) -> str:
    t = report["totals"]
    parts = [
        f"event_id={report['event_id']}",
        f"share={report['share_id']}",
        f"outcome={report['outcome']}",
    ]
    if report.get("reason"):
        parts.append(f"reason={report['reason']}")
    if report.get("tracking_id"):
        parts.append(f"tracking_id={report['tracking_id']}")
    parts.append(f"received={t['received']}")
    if t["translated"]:
        fields = sorted({item["field"] for s in report["sections"].values() for item in s["translated"]})
        parts.append(f"translated={t['translated']}[{','.join(fields)}]")
    return " ".join(parts)
