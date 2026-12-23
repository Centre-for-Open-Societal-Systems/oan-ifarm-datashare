"""Send an activity to the registry's Partner API (/partner/ingest_data) as a signed message."""
from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from urllib import error, parse, request

from jwt.api_jws import PyJWS

from .models import DatashareEvent
from .registry import (
    PAYLOAD_REFUSED_STATUSES,
    RegistryApiError,
    RegistryConfig,
    RegistryUnavailable,
    _error_text,
    _exact_number,
    build_section_payloads,
)

SIGNING_KEY_ENV = "IFARM_PARTNER_SIGNING_KEY"
PATH = "/partner/ingest_data"
DEFAULT_SEND_WHEN = {
    "planning": ["planned"],
    "cultivation": ["completed"],
    "sowing": ["completed"],
    "harvesting": ["completed"],
}


@dataclass(frozen=True)
class PartnerSettings:
    base_url: str
    sender_id: str
    key_id: str
    signing_key: str
    algorithm: str
    data_model: str
    send_when: dict[str, frozenset[str]]


def parse_partner_settings(raw: dict[str, Any]) -> PartnerSettings:
    values = {name: str(raw.get(name) or "").strip() for name in ("base_url", "sender_id", "key_id")}
    missing = [f"registry_api.partner.{name}" for name, value in values.items() if not value]
    signing_key = os.environ.get(SIGNING_KEY_ENV, "").strip().replace("\\n", "\n")
    if not signing_key:
        missing.append(SIGNING_KEY_ENV)
    if missing:
        raise ValueError(f"the Partner API needs {', '.join(missing)}")
    send_when = {**DEFAULT_SEND_WHEN, **(raw.get("send_when") or {})}
    for share_id, moments in send_when.items():
        if not isinstance(moments, list) or not moments:
            raise ValueError(f"registry_api.partner.send_when.{share_id} must be a list of moments")
    return PartnerSettings(
        base_url=values["base_url"].rstrip("/"),
        sender_id=values["sender_id"],
        key_id=values["key_id"],
        signing_key=signing_key,
        algorithm=str(raw.get("algorithm") or "EdDSA"),
        data_model=str(raw.get("data_model") or "IFARM_TO_CROP_INTAKE"),
        send_when={share: frozenset(map(str, moments)) for share, moments in send_when.items()},
    )


class PartnerApi:
    def __init__(self, config: RegistryConfig, settings: PartnerSettings) -> None:
        self.config = config
        self.settings = settings
        self._sign({})  # an unusable key stops the start, not the first message

    def is_complete(self, event: DatashareEvent) -> bool:
        return event.moment in self.settings.send_when.get(event.share_id, frozenset())

    def send(self, event: DatashareEvent) -> str:
        """Deliver one activity; the registry's tracking ID. It checks the content later, on its own."""
        body = json.dumps(self.envelope(event), ensure_ascii=False).encode("utf-8")
        url = f"{self.settings.base_url}{PATH}?{parse.urlencode({'data_model': self.settings.data_model})}"
        req = request.Request(url, data=body, method="POST", headers={"Content-Type": "application/json"})
        try:
            with request.urlopen(req, timeout=self.config.timeout_seconds) as resp:
                reply = json.loads(resp.read() or b"{}")
        except error.HTTPError as exc:
            if exc.code in PAYLOAD_REFUSED_STATUSES:
                raise RegistryApiError(PATH, exc.code, f"HTTP_{exc.code}", _error_text(exc)) from exc
            raise RegistryUnavailable(f"{PATH} HTTP {exc.code}") from exc
        except (error.URLError, TimeoutError, ConnectionError, json.JSONDecodeError) as exc:
            raise RegistryUnavailable(f"{PATH} unreachable: {exc}") from exc
        header = reply.get("response_header") or {}
        tracking_id = ((reply.get("response_body") or {}).get("response_payload") or {}).get("correlation_id")
        if header.get("response_status") != "SUCCESS" or not tracking_id:
            # Nothing is judged on content here: this is the partner, its key or the data model.
            raise RegistryUnavailable(
                f"{PATH} refused code={header.get('response_error_code')} "
                f"message={header.get('response_error_message')}"
            )
        return str(tracking_id)

    def envelope(self, event: DatashareEvent) -> dict[str, Any]:
        payload = {
            "schema": event.schema,
            "share_id": event.share_id,
            "moment": event.moment,
            "event_id": event.event_id,
            "record_id": event.record_id,
            "record_code": event.record_code,
            "record_version": event.record_version,
            "occurred_at": event.occurred_at,
            # Numbers as text, so both sides sign and check the same characters.
            "record": {
                name: [{key: _exact_number(value) for key, value in row.items()} for row in rows]
                for name, rows in build_section_payloads(event)
            },
        }
        return {
            "header": {
                "sender_id": self.settings.sender_id,
                "message_id": event.event_id,
                "message_ts": datetime.now(timezone.utc).isoformat(),
                "signature": self._sign(payload),
                "signature_algorithm": self.settings.algorithm,
            },
            "message": {"payload": payload},
        }

    def _sign(self, payload: dict[str, Any]) -> str:
        """Detached JWS over the payload as sorted, compact JSON."""
        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        token = PyJWS().encode(
            canonical.encode("utf-8"), self.settings.signing_key,
            algorithm=self.settings.algorithm, headers={"kid": self.settings.key_id},
        )
        protected, _, signature = token.split(".")
        return f"{protected}..{signature}"
