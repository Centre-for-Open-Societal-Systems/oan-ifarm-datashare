from __future__ import annotations

import json
import logging
import signal
import threading
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .audit import Auditor
from .config import AppConfig
from .locking import exclusive
from .models import DatashareEvent
from .partner_api import PartnerApi, parse_partner_settings
from .populate import EventPopulator
from .registry import RegistryUnavailable, parse_registry_config
from .store import EventStore

logger = logging.getLogger(__name__)

RETRY_BACKOFF_SECONDS = (5, 10, 20, 40, 60)


def process_payload(
    store: EventStore,
    payload: dict[str, Any],
    *,
    populator: EventPopulator | None = None,
    require_approval: bool = True,
) -> bool:
    """Parse one message, store if new."""
    event = DatashareEvent.from_dict(payload)
    with exclusive(store.directory / ".lock"):
        result = store.save(event)
        if populator is not None:
            pop_result = populator.populate(event, require_approval=require_approval)
            if pop_result.created:
                logger.info(
                    "populated mode=%s event_id=%s path=%s",
                    pop_result.mode,
                    pop_result.event_id,
                    pop_result.path,
                )
    return result.created


def process_json_text(
    store: EventStore,
    text: str,
    *,
    populator: EventPopulator | None = None,
    require_approval: bool = True,
) -> bool:
    payload = json.loads(text)
    if not isinstance(payload, dict):
        raise ValueError("message root must be a JSON object")
    return process_payload(
        store, payload, populator=populator, require_approval=require_approval
    )


class DeadLetters:
    """Messages that cannot be applied as they are, kept with the reason."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory

    def write(
        self, raw: bytes | str, error: BaseException, *, partition: int | None, offset: int | None
    ) -> Path:
        text = raw.decode("utf-8", "replace") if isinstance(raw, bytes) else raw
        try:
            message: Any = json.loads(text)
        except ValueError:
            message = None
        if isinstance(message, dict) and message.get("event_id"):
            share = _safe_name(str(message.get("share_id") or "unknown"))
            target = self.directory / share / f"{_safe_name(str(message['event_id']))}.json"
        else:
            target = self.directory / "_unreadable" / f"p{partition}-o{offset}.json"
        target.parent.mkdir(parents=True, exist_ok=True)
        record = {
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "error_type": type(error).__name__,
            "error": str(error),
            "partition": partition,
            "offset": offset,
            "message": message if message is not None else text,
        }
        target.write_text(json.dumps(record, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        return target


@dataclass
class Pipeline:
    store: EventStore
    populator: EventPopulator
    dead_letters: DeadLetters
    require_approval: bool
    registry_enabled: bool


def build_pipeline(config: AppConfig) -> Pipeline:
    registry_config = parse_registry_config(config.registry_api, fallback_timeout=config.direct_timeout_seconds)
    partner_api = None
    if registry_config.enabled:
        partner_api = PartnerApi(
            registry_config, parse_partner_settings(config.registry_api.get("partner") or {})
        )
    populator = EventPopulator(
        approval_directory=config.approval_directory,
        direct_directory=config.direct_directory,
        direct_target_url=config.direct_target_url,
        direct_timeout_seconds=config.direct_timeout_seconds,
        direct_bearer_token=config.direct_bearer_token,
        direct_retry_attempts=config.direct_retry_attempts,
        partner_api=partner_api,
        records_directory=config.records_directory,
        review_directory=config.review_directory,
        auditor=Auditor(config.audit_directory),
    )
    return Pipeline(
        store=EventStore(config.store.directory),
        populator=populator,
        dead_letters=DeadLetters(config.failed_directory),
        require_approval=config.require_approval,
        registry_enabled=registry_config.enabled,
    )


def handle_message(pipeline: Pipeline, raw: bytes, *, partition: int, offset: int) -> bool:
    """Apply one Kafka message."""
    try:
        process_json_text(
            pipeline.store,
            raw.decode("utf-8"),
            populator=pipeline.populator,
            require_approval=pipeline.require_approval,
        )
    except RegistryUnavailable as exc:
        logger.error(
            "registry unavailable, will retry partition=%s offset=%s: %s", partition, offset, exc
        )
        return False
    except Exception as exc:
        path = pipeline.dead_letters.write(raw, exc, partition=partition, offset=offset)
        logger.error(
            "set aside partition=%s offset=%s error=%s: %s path=%s",
            partition,
            offset,
            type(exc).__name__,
            exc,
            path,
        )
    return True


def build_kafka_consumer(config: AppConfig):
    try:
        from confluent_kafka import Consumer
    except ImportError as exc:
        raise SystemExit(
            "confluent-kafka is not installed. "
            'Run: pip install -e ".[kafka]" from the repo root'
        ) from exc

    kafka = config.kafka
    conf: dict[str, Any] = {
        "bootstrap.servers": kafka.bootstrap_servers,
        "security.protocol": kafka.security_protocol,
        "sasl.mechanisms": kafka.sasl_mechanism,
        "sasl.username": kafka.username,
        "sasl.password": kafka.password,
        "group.id": kafka.group_id,
        "auto.offset.reset": kafka.auto_offset_reset,
        "enable.auto.commit": False,
    }
    if kafka.ssl_ca_location:
        conf["ssl.ca.location"] = kafka.ssl_ca_location
    return Consumer(conf)


def run_forever(config: AppConfig) -> None:
    pipeline = build_pipeline(config)
    consumer = build_kafka_consumer(config)
    topic = config.kafka.topic
    consumer.subscribe([topic])
    logger.info(
        "listening bootstrap=%s topic=%s group=%s store=%s",
        config.kafka.bootstrap_servers,
        topic,
        config.kafka.group_id,
        config.store.directory,
    )
    logger.info(
        "processing mode=%s approval_dir=%s direct_dir=%s failed_dir=%s direct_target_url=%s registry_mode=%s",
        "approval" if config.require_approval else "direct",
        config.approval_directory,
        config.direct_directory,
        config.failed_directory,
        config.direct_target_url or "(disabled)",
        "enabled" if pipeline.registry_enabled else "disabled",
    )

    stop = threading.Event()

    def request_stop(signum, _frame):
        logger.info("%s received: stopping after the current message", signal.Signals(signum).name)
        stop.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    try:
        consume_loop(consumer, pipeline, sleep=stop.wait, stop=stop)
    finally:
        consumer.close()
        logger.info("stopped")


def consume_loop(
    consumer,
    pipeline: Pipeline,
    *,
    sleep,
    max_messages: int | None = None,
    stop: threading.Event | None = None,
) -> None:
    """Poll, apply and commit in order; a message is committed only once handled.

    ``stop`` is checked only between messages, so a message being applied is never cut
    off halfway (a half-applied message would be submitted again on restart).
    """
    from confluent_kafka import TopicPartition

    stop = stop or threading.Event()
    failures: dict[tuple[str, int, int], int] = {}
    handled = 0
    while not stop.is_set() and (max_messages is None or handled < max_messages):
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            logger.error("kafka error: %s", msg.error())
            continue
        handled += 1
        key = (msg.topic(), msg.partition(), msg.offset())
        if handle_message(pipeline, msg.value() or b"", partition=msg.partition(), offset=msg.offset()):
            failures.pop(key, None)
            consumer.commit(message=msg, asynchronous=False)
            continue
        failures[key] = failures.get(key, 0) + 1
        delay = RETRY_BACKOFF_SECONDS[min(failures[key], len(RETRY_BACKOFF_SECONDS)) - 1]
        logger.warning(
            "retry %s of partition=%s offset=%s in %ss", failures[key], msg.partition(), msg.offset(), delay
        )
        consumer.seek(TopicPartition(msg.topic(), msg.partition(), msg.offset()))
        sleep(delay)


def _safe_name(value: str) -> str:
    return "".join(ch if ch.isalnum() or ch in "-._" else "_" for ch in value)
