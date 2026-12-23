from __future__ import annotations

import json
import logging
from dataclasses import dataclass, replace
from pathlib import Path
from urllib import error, request

from .models import DatashareEvent
from .audit import Auditor
from .locations import KebeleCodes
from .partner_api import PartnerApi
from .records import RecordLedger, RecordState
from .registry import RegistryUnavailable, farmer_identity_issue
from .values import Translation, apply_value_maps, fill_production_season

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class PopulateResult:
    event_id: str
    mode: str
    path: Path
    created: bool


class EventPopulator:
    """Writes one processed event file into approval or direct folder."""

    def __init__(
        self,
        approval_directory: Path,
        direct_directory: Path,
        *,
        direct_target_url: str | None = None,
        direct_timeout_seconds: int = 15,
        direct_bearer_token: str | None = None,
        direct_retry_attempts: int = 3,
        partner_api: PartnerApi | None = None,
        auditor: Auditor | None = None,
        records_directory: Path | None = None,
        review_directory: Path | None = None,
    ) -> None:
        self.approval_directory = approval_directory
        self.direct_directory = direct_directory
        self.direct_target_url = direct_target_url
        self.direct_timeout_seconds = direct_timeout_seconds
        self.direct_bearer_token = direct_bearer_token
        self.direct_retry_attempts = direct_retry_attempts
        self.partner_api = partner_api
        table = partner_api.config.kebele_codes if partner_api else None
        self.kebele_codes = KebeleCodes.load(table) if table else None
        self.auditor = auditor
        self.ledger = RecordLedger(records_directory or direct_directory.parent / "records")
        self.review_directory = review_directory or direct_directory.parent / "review"
        self.approval_directory.mkdir(parents=True, exist_ok=True)
        self.direct_directory.mkdir(parents=True, exist_ok=True)

    def populate(self, event: DatashareEvent, require_approval: bool) -> PopulateResult:
        """Queue or apply one event. Safe to call again for an event already handled."""
        if require_approval:
            target = self._path_for(self.approval_directory, event)
            return self._write_once(target, event, self._payload_for(event, "approval"))

        applied = self._path_for(self.direct_directory, event)
        if applied.is_file():
            return PopulateResult(
                event_id=event.event_id, mode="direct", path=applied, created=False
            )

        held = self._path_for(self.approval_directory, event)
        if self.partner_api is not None:
            return self._send_once(event, applied, held)

        payload = self._payload_for(event, "direct")
        if self.direct_target_url:
            self._post_direct_payload(payload)
        _write_json(applied, payload)
        _remove_if_held(held)
        return PopulateResult(
            event_id=event.event_id, mode="direct", path=applied, created=True
        )

    def _translate(self, event, value_maps) -> tuple[DatashareEvent, list[Translation]]:
        event, translations = apply_value_maps(fill_production_season(event), value_maps)
        if self.kebele_codes is not None:
            event, moved = self.kebele_codes.translate(event)
            translations = translations + moved
        return event, translations

    def _send_once(self, event, applied: Path, held: Path) -> PopulateResult:
        """Keep the newest version until the activity is complete, then send it once.

        The registry cannot update or delete what it received, so what follows goes to a person.
        """
        review = self._path_for(self.review_directory, event)
        if review.is_file():
            return PopulateResult(event_id=event.event_id, mode="review", path=review, created=False)
        if not event.record_id:
            return self._set_for_review(event, None, "no_record_id", held)
        known = self.ledger.load(event)
        if known is not None and known.supersedes(event):
            return self._skip_superseded(event, known, held)
        if known is not None and (
            known.state in ("sent", "draft", "final")
            or known.state == "sending" and known.event_id != event.event_id
        ):
            change = "deleted" if event.moment == "deleted" else "changed"
            return self._set_for_review(event, known, f"{change}_after_sending", held)
        if event.moment == "deleted":
            self._drop_older_held(event, known)
            return self._delete(event, applied, held)

        completed = self.partner_api.is_complete(event) or bool(known and known.completed)
        waiting = RecordState(event.record_version, event.event_id, "held", completed=completed)
        reason = farmer_identity_issue(event) if completed else "not_complete"
        if reason:
            payload = self._payload_for(event, "held")
            payload["hold_reason"] = reason
            result = self._write_once(held, event, payload)
            self.ledger.save(event, waiting)
            self._drop_older_held(event, known)
            if result.created:
                logger.info("held share_id=%s event_id=%s reason=%s", event.share_id, event.event_id, reason)
                self._audit(event, event, "held", reason, [])
            return result

        translated, translations = self._translate(event, self.partner_api.config.value_maps)
        # Noted before sending: after a lost reply only this same event may be sent again.
        self.ledger.save(event, replace(waiting, state="sending"))
        try:
            tracking_id = self.partner_api.send(translated)
        except RegistryUnavailable:
            raise
        except Exception as exc:
            self.ledger.save(event, waiting)
            self._audit(event, translated, "refused", str(exc), translations)
            raise
        self.ledger.save(event, replace(waiting, state="sent", tracking_id=tracking_id))
        payload = self._payload_for(translated, "direct")
        payload["tracking_id"] = tracking_id
        _write_json(applied, payload)
        _remove_if_held(held)
        self._drop_older_held(event, known)
        logger.info("sent share_id=%s event_id=%s tracking_id=%s", event.share_id, event.event_id, tracking_id)
        self._audit(event, translated, "sent", None, translations, tracking_id)
        return PopulateResult(event_id=event.event_id, mode="direct", path=applied, created=True)

    def _drop_older_held(self, event, known: RecordState | None) -> None:
        if known is not None and known.event_id != event.event_id:
            name = Path(_safe_name(event.share_id)) / f"{_safe_name(known.event_id)}.json"
            _remove_if_held(self.approval_directory / name)

    def _skip_superseded(self, event, known: RecordState, held: Path) -> PopulateResult:
        _remove_if_held(held)
        logger.info(
            "superseded share_id=%s event_id=%s record_version=%s applied_version=%s",
            event.share_id, event.event_id, event.record_version, known.record_version,
        )
        return PopulateResult(event_id=event.event_id, mode="superseded", path=held, created=False)

    def _delete(self, event, applied: Path, held: Path) -> PopulateResult:
        """An activity deleted before it was sent: nothing reaches the registry."""
        self.ledger.save(event, RecordState(event.record_version, event.event_id, "deleted"))
        _remove_if_held(held)
        _write_json(applied, self._payload_for(event, "direct"))
        logger.info("deleted before sending share_id=%s event_id=%s", event.share_id, event.event_id)
        self._audit(event, event, "deleted", "never sent", [])
        return PopulateResult(event_id=event.event_id, mode="deleted", path=applied, created=True)

    def _set_for_review(self, event, known: RecordState | None, reason, held):
        target = self._path_for(self.review_directory, event)
        payload = self._payload_for(event, "review")
        payload["review_reason"] = reason
        if known is not None and known.tracking_id:
            payload["tracking_id"] = known.tracking_id
        _write_json(target, payload)
        _remove_if_held(held)
        if known is not None:
            self.ledger.save(event, replace(known, record_version=event.record_version, event_id=event.event_id))
        logger.warning(
            "needs review share_id=%s event_id=%s reason=%s path=%s",
            event.share_id, event.event_id, reason, target,
        )
        self._audit(event, event, "review", reason, [])
        return PopulateResult(event_id=event.event_id, mode="review", path=target, created=True)

    def _audit(self, received, event, outcome, reason, translations, tracking_id: str | None = None):
        if self.auditor is None:
            return
        self.auditor.record(
            received, event, outcome=outcome, reason=reason, translations=translations, tracking_id=tracking_id,
        )

    def _write_once(
        self, target: Path, event: DatashareEvent, payload: dict[str, object]
    ) -> PopulateResult:
        mode = str(payload["mode"])
        if target.is_file():
            return PopulateResult(
                event_id=event.event_id, mode=mode, path=target, created=False
            )
        _write_json(target, payload)
        return PopulateResult(
            event_id=event.event_id, mode=mode, path=target, created=True
        )

    def _path_for(self, base: Path, event: DatashareEvent) -> Path:
        return base / _safe_name(event.share_id) / f"{_safe_name(event.event_id)}.json"

    @staticmethod
    def _payload_for(event: DatashareEvent, mode: str) -> dict[str, object]:
        return {
            "mode": mode,
            "event_id": event.event_id,
            "share_id": event.share_id,
            "moment": event.moment,
            "record_code": event.record_code,
            "record_version": event.record_version,
            "occurred_at": event.occurred_at,
            "record": event.record,
        }

    def _post_direct_payload(self, payload: dict[str, object]) -> None:
        body = json.dumps(payload).encode("utf-8")
        req = request.Request(
            self.direct_target_url or "",
            data=body,
            method="POST",
            headers=_build_headers(self.direct_bearer_token),
        )
        last_error: Exception | None = None
        for attempt in range(1, max(1, self.direct_retry_attempts) + 1):
            try:
                with request.urlopen(req, timeout=self.direct_timeout_seconds) as resp:
                    resp.read()
                    return
            except error.HTTPError as exc:
                if exc.code in {408, 409, 425, 429, 500, 502, 503, 504} and attempt < self.direct_retry_attempts:
                    continue
                raise RuntimeError(
                    f"direct post failed HTTP {exc.code} for {self.direct_target_url}"
                ) from exc
            except error.URLError as exc:
                last_error = exc
                if attempt < self.direct_retry_attempts:
                    continue
        raise RuntimeError(
            f"direct post failed for {self.direct_target_url}: {getattr(last_error, 'reason', last_error)}"
        ) from last_error


def _remove_if_held(path: Path) -> None:
    """Delete a hold note; an approval-mode file at the same path is left alone."""
    try:
        if json.loads(path.read_text(encoding="utf-8")).get("mode") == "held":
            path.unlink()
    except (OSError, ValueError):
        pass


def _write_json(target: Path, payload: dict[str, object]) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(
        json.dumps(payload, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )


def _safe_name(value: str) -> str:
    return "".join(ch if ch.isalnum() or ch in "-._" else "_" for ch in value)


def _build_headers(bearer_token: str | None) -> dict[str, str]:
    headers = {"Content-Type": "application/json"}
    if bearer_token:
        headers["Authorization"] = f"Bearer {bearer_token}"
    return headers
