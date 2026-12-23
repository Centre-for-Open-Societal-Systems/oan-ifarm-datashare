"""The Kafka loop never loses a message."""
import json
import threading
from pathlib import Path

import pytest

from ifarm_datashare.consumer import DeadLetters, Pipeline, consume_loop
from ifarm_datashare.populate import EventPopulator
from ifarm_datashare.registry import RegistryApiError, RegistryUnavailable, parse_registry_config
from ifarm_datashare.store import EventStore

COMPLETE = [{"farmer_id": "FR-0000000001", "fayda_fan_id": "1234567890123456"}]


def _message(event_id, rows=COMPLETE):
    return json.dumps({
        "schema": "ifarm.datashare.farm-management.v1", "share_id": "harvesting",
        "moment": "completed", "event_id": event_id, "record_id": f"rec-{event_id}", "record_version": 1,
        "record": {"crop_farmer_lookup": rows, "cs_common_intake_season": [{"crop_year": "2026"}]},
    }).encode()


class Msg:
    def __init__(self, offset, value, partition=0):
        self._offset, self._value, self._partition = offset, value, partition

    def error(self): return None
    def topic(self): return "t"
    def partition(self): return self._partition
    def offset(self): return self._offset
    def value(self): return self._value


class FakeConsumer:
    """One partition; poll returns from the current position, seek rewinds."""

    def __init__(self, values):
        self.log = [Msg(i, v) for i, v in enumerate(values)]
        self.position = 0
        self.commits = []

    def poll(self, timeout):
        if self.position >= len(self.log):
            raise KeyboardInterrupt
        msg = self.log[self.position]
        self.position += 1
        return msg

    def seek(self, tp):
        self.position = tp.offset

    def commit(self, message, asynchronous):
        assert asynchronous is False
        self.commits.append(message.offset())


class Partner:
    """The Partner API, answering with the given outcomes in turn."""

    def __init__(self, outcomes):
        self.outcomes = list(outcomes)
        self.config = parse_registry_config({"enabled": True}, fallback_timeout=1)
        self.submitted = []

    def is_complete(self, event):
        return event.moment == "completed"

    def send(self, event):
        outcome = self.outcomes.pop(0) if self.outcomes else "ok"
        if isinstance(outcome, Exception):
            raise outcome
        self.submitted.append(event.event_id)
        return "track-" + event.event_id


def _pipeline(tmp_path: Path, partner) -> Pipeline:
    return Pipeline(
        store=EventStore(tmp_path / "events"),
        populator=EventPopulator(
            tmp_path / "approval_queue", tmp_path / "direct_applied", partner_api=partner
        ),
        dead_letters=DeadLetters(tmp_path / "failed"),
        require_approval=False,
        registry_enabled=True,
    )


def _run(consumer, pipeline):
    sleeps = []
    with pytest.raises(KeyboardInterrupt):
        consume_loop(consumer, pipeline, sleep=sleeps.append)
    return sleeps


def test_outage_retries_the_same_message_and_never_commits_past_it(tmp_path):
    down = RegistryUnavailable("connection refused")
    partner = Partner([down, down, "ok", "ok"])
    consumer = FakeConsumer([_message("e0"), _message("e1")])

    sleeps = _run(consumer, _pipeline(tmp_path, partner))

    assert partner.submitted == ["e0", "e1"]  # in order, e0 not skipped
    assert consumer.commits == [0, 1]           # nothing committed while e0 waited
    assert sleeps == [5, 10]                    # backed off twice


def test_stop_during_a_message_finishes_and_commits_it_then_exits(tmp_path):
    stop = threading.Event()

    class StopMidSend(Partner):
        def send(self, event):
            stop.set()  # SIGTERM arrives while the activity is being sent
            return super().send(event)

    partner = StopMidSend([])
    consumer = FakeConsumer([_message("e0"), _message("e1")])

    consume_loop(consumer, _pipeline(tmp_path, partner), sleep=stop.wait, stop=stop)

    assert partner.submitted == ["e0"]  # e0 completed, e1 left for the next pod
    assert consumer.commits == [0]
    assert any((tmp_path / "direct_applied").rglob("e0.json"))


def test_stop_during_backoff_exits_without_committing(tmp_path):
    stop = threading.Event()
    consumer = FakeConsumer([_message("e0")])

    def sleep(delay):
        stop.set()

    consume_loop(
        consumer, _pipeline(tmp_path, Partner([RegistryUnavailable("down")])), sleep=sleep, stop=stop
    )

    assert consumer.commits == []  # e0 is redelivered on restart


def test_refused_message_is_set_aside_and_committed(tmp_path):
    refused = RegistryApiError("/partner/ingest_data", 422, "HTTP_422", "not JSON the registry can read")
    partner = Partner([refused, "ok"])
    consumer = FakeConsumer([_message("e0"), _message("e1")])

    _run(consumer, _pipeline(tmp_path, partner))

    assert consumer.commits == [0, 1]
    assert partner.submitted == ["e1"]
    note = json.loads((tmp_path / "failed" / "harvesting" / "e0.json").read_text(encoding="utf-8"))
    assert note["error_type"] == "RegistryApiError"
    assert "HTTP_422" in note["error"]
    assert note["message"]["event_id"] == "e0"


def test_unreadable_message_is_set_aside_by_position(tmp_path):
    consumer = FakeConsumer([b"not json", _message("e1")])
    _run(consumer, _pipeline(tmp_path, Partner([])))
    assert consumer.commits == [0, 1]
    note = json.loads((tmp_path / "failed" / "_unreadable" / "p0-o0.json").read_text(encoding="utf-8"))
    assert note["message"] == "not json"


def test_farmer_without_any_id_is_held_and_committed(tmp_path):
    consumer = FakeConsumer([_message("e0", [{"farmer_id": None, "fayda_fan_id": None}])])
    partner = Partner([])
    _run(consumer, _pipeline(tmp_path, partner))
    assert consumer.commits == [0]
    assert partner.submitted == []
    assert (tmp_path / "approval_queue" / "harvesting" / "e0.json").is_file()
