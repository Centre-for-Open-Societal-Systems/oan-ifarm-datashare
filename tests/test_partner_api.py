from __future__ import annotations

import io
import json
from pathlib import Path
from urllib import error

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from jwt.api_jws import PyJWS

from ifarm_datashare import partner_api
from ifarm_datashare.models import DatashareEvent
from ifarm_datashare.partner_api import PartnerApi, parse_partner_settings
from ifarm_datashare.populate import EventPopulator
from ifarm_datashare.records import RecordState
from ifarm_datashare.registry import RegistryApiError, RegistryUnavailable, parse_registry_config

KEY = Ed25519PrivateKey.generate()
PEM = KEY.private_bytes(
    serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()).decode()
RAW = {"base_url": "http://partner/", "sender_id": "ifarm_datashare", "key_id": "k1"}


def _config():
    return parse_registry_config(
        {"enabled": True, "value_maps": {"commodity": {"Tef": "teff"}}}, fallback_timeout=1)


@pytest.fixture
def api(monkeypatch):
    monkeypatch.setenv(partner_api.SIGNING_KEY_ENV, PEM)
    api = PartnerApi(_config(), parse_partner_settings(RAW))
    api.requests, api.replies = [], []

    def urlopen(req, timeout):
        api.requests.append((req.full_url, json.loads(req.data)))
        reply = api.replies.pop(0) if api.replies else {
            "response_header": {"response_status": "SUCCESS"},
            "response_body": {"response_payload": {"correlation_id": f"track-{len(api.requests)}"}}}
        if isinstance(reply, Exception):
            raise reply
        return io.BytesIO(json.dumps(reply).encode())

    monkeypatch.setattr(partner_api.request, "urlopen", urlopen)
    return api


def _event(version, moment="completed", farmer_id="FR-0000000001", area=1.4, share_id="sowing"):
    details = {"sowing": "cs_sowing_details", "planning": "cs_planning_details"}[share_id]
    return DatashareEvent.from_dict({
        "schema": "ifarm.datashare.farm-management.v1", "share_id": share_id, "moment": moment,
        "event_id": f"e{version}-{moment}", "record_id": "rec-1", "record_version": version,
        "record": {"crop_farmer_lookup": [{"farmer_id": farmer_id}],
                   details: [{"land_id": "P1", "commodity": "Tef", "area_sown": area}]}})


def _run(tmp_path: Path, api, *events, **kwargs):
    populator = EventPopulator(tmp_path / "approval_queue", tmp_path / "direct_applied", partner_api=api, **kwargs)
    return [populator.populate(e, require_approval=False).mode for e in events]


def _files(tmp_path: Path, folder: str) -> list[str]:
    return sorted(p.stem for p in (tmp_path / folder).glob("*/*.json"))


def _sent(api) -> list[str]:
    return [body["header"]["message_id"] for _, body in api.requests]


def test_only_the_completed_version_is_sent_and_only_once(tmp_path, api):
    modes = _run(tmp_path, api, _event(1, "planned"), _event(2, "changed"), _event(3), _event(3), _event(2, "started"))
    assert modes == ["held", "held", "direct", "direct", "superseded"]
    assert _sent(api) == ["e3-completed"]
    assert _files(tmp_path, "approval_queue") == [] and _files(tmp_path, "direct_applied") == ["e3-completed"]


def test_message_is_signed_translated_and_names_its_data_model(tmp_path, api):
    _run(tmp_path, api, _event(3))
    url, body = api.requests[0]
    assert url == "http://partner/partner/ingest_data?data_model=IFARM_TO_CROP_INTAKE"
    payload = body["message"]["payload"]
    assert payload["record"]["cs_sowing_details"][0] == {"land_id": "P1", "commodity": "teff", "area_sown": "1.4"}
    protected, _, signature = body["header"]["signature"].split(".")
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    from jwt.utils import base64url_encode
    token = f"{protected}.{base64url_encode(canonical).decode()}.{signature}"
    assert PyJWS().decode_complete(token, KEY.public_key(), algorithms=["EdDSA"])["header"]["kid"] == "k1"


def test_changes_and_deletes_after_sending_go_to_review(tmp_path, api):
    assert _run(tmp_path, api, _event(3), _event(4, "changed", area=1.6), _event(5, "deleted")) == [
        "direct", "review", "review"]
    assert _sent(api) == ["e3-completed"]
    note = json.loads(next((tmp_path / "review").glob("*/e5-deleted.json")).read_text(encoding="utf-8"))
    assert note["review_reason"] == "deleted_after_sending" and note["tracking_id"] == "track-1"


def test_activity_deleted_before_sending_is_never_sent(tmp_path, api):
    assert _run(tmp_path, api, _event(1, "planned"), _event(4, "deleted"), _event(3)) == [
        "held", "deleted", "superseded"]
    assert api.requests == [] and _files(tmp_path, "approval_queue") == []


def test_completed_activity_without_farmer_id_is_sent_when_a_later_version_names_the_farmer(tmp_path, api):
    assert _run(tmp_path, api, _event(3, farmer_id=None), _event(4, "changed")) == ["held", "direct"]
    assert _sent(api) == ["e4-changed"] and _files(tmp_path, "approval_queue") == []


def test_completed_activity_with_only_a_fayda_id_is_sent_for_the_registry_to_find_the_farmer(tmp_path, api):
    event = _event(3, farmer_id=None)
    event.record["crop_farmer_lookup"] = [{"fayda_fan_id": "1234567890123456"}]
    assert _run(tmp_path, api, event) == ["direct"]
    _, body = api.requests[0]
    assert body["message"]["payload"]["record"]["crop_farmer_lookup"][0]["fayda_id"] == "1234567890123456"


def test_planning_is_sent_when_planned(tmp_path, api):
    assert _run(tmp_path, api, _event(1, "planned", share_id="planning")) == ["direct"]


@pytest.mark.parametrize("reply", [
    TimeoutError(), error.HTTPError("u", 503, "down", {}, io.BytesIO()),
    {"response_header": {"response_status": "ERROR", "response_error_code": "PARTNER"}}])
def test_lost_or_refused_delivery_is_retried_as_the_same_message(tmp_path, api, reply):
    api.replies.append(reply)
    with pytest.raises(RegistryUnavailable):
        _run(tmp_path, api, _event(3))
    assert _run(tmp_path, api, _event(3)) == ["direct"]
    assert _sent(api) == ["e3-completed", "e3-completed"]


def test_change_after_a_lost_reply_goes_to_review_because_the_first_may_have_arrived(tmp_path, api):
    api.replies.append(TimeoutError())
    with pytest.raises(RegistryUnavailable):
        _run(tmp_path, api, _event(3))
    assert _run(tmp_path, api, _event(4, "changed")) == ["review"]
    assert _sent(api) == ["e3-completed"]


def test_unreadable_content_can_be_corrected_by_a_newer_version(tmp_path, api):
    api.replies.append(error.HTTPError("u", 422, "bad", {}, io.BytesIO(b"bad")))
    with pytest.raises(RegistryApiError):
        _run(tmp_path, api, _event(3))
    assert _run(tmp_path, api, _event(4, "changed")) == ["direct"]


def test_an_intake_recorded_by_an_earlier_version_is_never_sent_again(tmp_path, api):
    populator = EventPopulator(tmp_path / "approval_queue", tmp_path / "direct_applied", partner_api=api)
    populator.ledger.save(_event(3), RecordState(3, "e3-completed", "final", "sub-1", "root-1"))
    assert _run(tmp_path, api, _event(4)) == ["review"]
    assert api.requests == []


def test_partner_api_without_its_settings_does_not_start(monkeypatch):
    monkeypatch.delenv(partner_api.SIGNING_KEY_ENV, raising=False)
    with pytest.raises(ValueError, match="key_id, IFARM_PARTNER_SIGNING_KEY"):
        parse_partner_settings({**RAW, "key_id": ""})
