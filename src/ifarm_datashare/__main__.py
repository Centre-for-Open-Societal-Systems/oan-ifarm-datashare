from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from collections import Counter
from pathlib import Path

from .config import load_config
from .consumer import Pipeline, build_pipeline, process_json_text, process_payload, run_forever
from .models import DatashareEvent
from .populate import EventPopulator
from .registry import RegistryUnavailable
from .store import EventStore


def main(argv: list[str] | None = None) -> int:
    _load_dotenv()

    parser = argparse.ArgumentParser(
        description="iFarm datashare consumer (receive, log, store raw JSON)."
    )
    parser.add_argument(
        "--config",
        help="Path to config.yaml (default: IFARM_DATASHARE_CONFIG or ./config.yaml)",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("consume", help="Connect to Kafka and store every new message")
    sub.add_parser("summary", help="Show counts by share_id and moment from stored events")
    sub.add_parser(
        "retry",
        help="Apply held events and set-aside messages again (after fixing the cause)",
    )
    audit = sub.add_parser(
        "audit", help="Show what was received and what was sent, per event"
    )
    audit.add_argument("--last", type=int, default=20, help="How many events to show (default 20)")

    replay = sub.add_parser(
        "replay-samples",
        help="Process local sample JSON files (no Kafka needed)",
    )
    replay.add_argument(
        "paths",
        nargs="*",
        type=Path,
        help="Sample files or directories (default: ./samples)",
    )

    args = parser.parse_args(argv)

    if args.command == "replay-samples":
        return _replay_samples(args)
    if args.command == "summary":
        return _summary(args)

    config = load_config(args.config)
    logging.basicConfig(
        level=getattr(logging, config.log_level, logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    if args.command == "retry":
        return retry_pending(build_pipeline(config))
    if args.command == "audit":
        return audit_report(config, args.last)
    run_forever(config)
    return 0


def retry_pending(pipeline: Pipeline) -> int:
    """Re-apply every held event and set-aside message; report what is left."""
    approval_dir = pipeline.populator.approval_directory
    counts: Counter[str] = Counter()

    for path in sorted(approval_dir.glob("*/*.json")):
        note = _read_pending(path)
        if note is None:
            continue
        if note.get("mode") != "held":
            continue
        message = pipeline.store.load(str(note.get("event_id")))
        if message is None:
            logging.error("held event not in the event store event_id=%s", note.get("event_id"))
            counts["missing"] += 1
            continue
        counts[_retry_one(pipeline, message, path)] += 1

    failed_dir = pipeline.dead_letters.directory
    for path in sorted(failed_dir.glob("*/*.json")):
        record = _read_pending(path)
        if record is None:
            continue
        message = record.get("message")
        if not isinstance(message, dict):
            logging.error("not a readable event, fix it by hand: %s", path)
            counts["unreadable"] += 1
            continue
        counts[_retry_one(pipeline, message, path)] += 1

    print("retry: " + ", ".join(f"{k}={v}" for k, v in sorted(counts.items())) if counts else "retry: nothing pending")
    return 1 if counts["registry_unavailable"] else 0


def _read_pending(path: Path) -> dict | None:
    """A pending file, or None when the running consumer has just removed it."""
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None


def _retry_one(pipeline: Pipeline, message: dict, path: Path) -> str:
    try:
        process_payload(
            pipeline.store, message, populator=pipeline.populator,
            require_approval=pipeline.require_approval,
        )
    except RegistryUnavailable as exc:
        logging.error("registry unavailable, left as is: %s (%s)", path, exc)
        return "registry_unavailable"
    except Exception as exc:
        logging.error("still refused %s: %s: %s", path, type(exc).__name__, exc)
        return "still_failed"
    if path.parent.parent == pipeline.dead_letters.directory:
        path.unlink(missing_ok=True)
    return _state(pipeline, message)


def _state(pipeline: Pipeline, message: dict) -> str:
    """Where an event stands now: applied, review, still_held or superseded."""
    populator = pipeline.populator
    name = f"{_safe(str(message.get('share_id')))}/{_safe(str(message.get('event_id')))}.json"
    if (populator.direct_directory / name).is_file():
        return "applied"
    if (populator.review_directory / name).is_file():
        return "review"
    held = populator.approval_directory / name
    try:
        if json.loads(held.read_text(encoding="utf-8")).get("mode") == "held":
            return "still_held"
    except (OSError, ValueError):
        pass
    known = populator.ledger.load(DatashareEvent.from_dict(message))
    if known is not None and known.event_id != message.get("event_id"):
        return "superseded"
    return "unknown"


def _safe(value: str) -> str:
    return "".join(ch if ch.isalnum() or ch in "-._" else "_" for ch in value)


def audit_report(config, limit: int) -> int:
    """Print the latest audit lines: what was received and what was sent."""
    from .audit import summary_line

    files = sorted(config.audit_directory.glob("*.jsonl"))
    lines: list[dict] = []
    for path in files:
        for raw in path.read_text(encoding="utf-8").splitlines():
            if raw.strip():
                lines.append(json.loads(raw))
    if not lines:
        print(f"no audit yet in {config.audit_directory}")
        return 0
    for report in lines[-limit:]:
        print(f"{report['at'][:19]}  {summary_line(report)}")
        for key, section in report["sections"].items():
            print(f"    {key}: received {len(section['received'])} fields")
            for item in section.get("translated", []):
                print(f"        translated {item['field']}: {item['from']!r} -> {item['to']!r}")
    outcomes = Counter(r["outcome"] for r in lines)
    print("\ntotals: " + ", ".join(f"{k}={v}" for k, v in sorted(outcomes.items())) + f" (events audited: {len(lines)})")
    return 0


def _replay_samples(args: argparse.Namespace) -> int:
    config_path = args.config
    store_dir = Path("data/events").resolve()
    log_level = "INFO"

    if config_path:
        import yaml

        raw = yaml.safe_load(Path(config_path).read_text(encoding="utf-8")) or {}
        store_raw = raw.get("store") or {}
        logging_raw = raw.get("logging") or {}
        store_dir = Path(store_raw.get("directory") or store_dir)
        if not store_dir.is_absolute():
            store_dir = (Path(config_path).parent / store_dir).resolve()
        log_level = str(logging_raw.get("level") or log_level).upper()
        os.environ.setdefault("IFARM_DATASHARE_PASSWORD", "offline-replay-unused")

    logging.basicConfig(
        level=getattr(logging, log_level, logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    roots = args.paths or [Path(__file__).resolve().parents[2] / "samples"]
    files: list[Path] = []
    for root in roots:
        if root.is_dir():
            files.extend(sorted(root.glob("**/*.json")))
        elif root.is_file():
            files.append(root)
        else:
            logging.error("path not found: %s", root)
            return 1

    if config_path:
        pipeline = build_pipeline(load_config(config_path))
        created = 0
        for path in files:
            if process_json_text(
                pipeline.store,
                path.read_text(encoding="utf-8"),
                populator=pipeline.populator,
                require_approval=pipeline.require_approval,
            ):
                created += 1
            logging.info("replayed %s", path)
        logging.info("done files=%s newly_stored=%s store=%s", len(files), created, pipeline.store.directory)
        return 0

    store = EventStore(store_dir)
    approval_dir = _resolve_processing_dir_from_config(
        config_path, key="approval_directory", default="./data/approval_queue"
    )
    direct_dir = _resolve_processing_dir_from_config(
        config_path, key="direct_directory", default="./data/direct_applied"
    )
    populator = EventPopulator(
        approval_directory=approval_dir,
        direct_directory=direct_dir,
        direct_target_url=os.environ.get("IFARM_DIRECT_TARGET_URL", "").strip() or None,
        direct_timeout_seconds=_read_int_env("IFARM_DIRECT_TIMEOUT_SECONDS", default=15),
        direct_bearer_token=os.environ.get("IFARM_DIRECT_BEARER_TOKEN", "").strip() or None,
        direct_retry_attempts=_read_int_env("IFARM_DIRECT_RETRY_ATTEMPTS", default=3),
    )
    require_approval = _read_bool_env("IFARM_REQUIRE_APPROVAL", default=True)
    created = 0
    for path in files:
        text = path.read_text(encoding="utf-8")
        json.loads(text)
        if process_json_text(
            store,
            text,
            populator=populator,
            require_approval=require_approval,
        ):
            created += 1
        logging.info("replayed %s", path)

    logging.info("done files=%s newly_stored=%s store=%s", len(files), created, store_dir)
    return 0


def _summary(args: argparse.Namespace) -> int:
    root = _resolve_store_dir_from_config(args.config)
    if not root.is_dir():
        print(f"no events folder yet: {root}")
        return 0

    counts: Counter[tuple[str, str]] = Counter()
    total = 0
    for path in sorted(root.glob("**/*.json")):
        payload = json.loads(path.read_text(encoding="utf-8"))
        event = DatashareEvent.from_dict(payload)
        counts[(event.share_id, event.moment)] += 1
        total += 1

    print(f"events folder: {root}")
    print(f"total events: {total}")
    if total == 0:
        return 0

    print("counts by share_id + moment:")
    for (share_id, moment), count in sorted(counts.items()):
        print(f"- {share_id:12s} | {moment:10s} | {count}")
    return 0


def _resolve_store_dir_from_config(config_path: str | None) -> Path:
    if not config_path:
        return Path("data/events").resolve()

    import yaml

    path = Path(config_path)
    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    store_raw = raw.get("store") or {}
    store_dir = Path(store_raw.get("directory") or "./data/events")
    if not store_dir.is_absolute():
        store_dir = (path.parent / store_dir).resolve()
    return store_dir


def _resolve_processing_dir_from_config(
    config_path: str | None, *, key: str, default: str
) -> Path:
    if not config_path:
        return Path(default).resolve()

    import yaml

    path = Path(config_path)
    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    processing_raw = raw.get("processing") or {}
    value = Path(processing_raw.get(key) or default)
    if not value.is_absolute():
        value = (path.parent / value).resolve()
    return value


def _read_bool_env(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    value = raw.strip().lower()
    if value in {"1", "true", "yes", "on"}:
        return True
    if value in {"0", "false", "no", "off"}:
        return False
    raise ValueError(
        f"{name} must be true/false (or 1/0, yes/no, on/off); got: {raw!r}"
    )


def _read_int_env(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        value = int(raw.strip())
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer; got: {raw!r}") from exc
    if value <= 0:
        raise ValueError(f"{name} must be > 0; got: {value}")
    return value


def _load_dotenv() -> None:
    """
    Load KEY=VALUE pairs from .env if present.

    Existing environment variables are never overwritten.
    """
    candidates = [
        Path.cwd() / ".env",
        Path(__file__).resolve().parents[2] / ".env",
    ]
    dotenv_path = next((p for p in candidates if p.is_file()), None)
    if dotenv_path is None:
        return

    for raw_line in dotenv_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        if not key:
            continue
        value = value.strip().strip("'").strip('"')
        os.environ.setdefault(key, value)


if __name__ == "__main__":
    sys.exit(main())
