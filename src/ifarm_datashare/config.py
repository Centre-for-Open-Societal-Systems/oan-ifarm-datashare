from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml


@dataclass(frozen=True)
class KafkaConfig:
    bootstrap_servers: str
    security_protocol: str
    sasl_mechanism: str
    username: str
    password: str
    topic: str
    group_id: str
    auto_offset_reset: str
    ssl_ca_location: str | None = None


@dataclass(frozen=True)
class StoreConfig:
    directory: Path


@dataclass(frozen=True)
class AppConfig:
    kafka: KafkaConfig
    store: StoreConfig
    log_level: str
    require_approval: bool
    approval_directory: Path
    direct_directory: Path
    direct_target_url: str | None
    direct_timeout_seconds: int
    direct_bearer_token: str | None
    direct_retry_attempts: int
    registry_api: dict[str, Any]
    failed_directory: Path = Path("data/failed")
    audit_directory: Path = Path("data/audit")
    records_directory: Path = Path("data/records")
    review_directory: Path = Path("data/review")


def load_config(path: str | Path | None = None) -> AppConfig:
    config_path = Path(
        path
        or os.environ.get("IFARM_DATASHARE_CONFIG")
        or Path(__file__).resolve().parents[2] / "config.yaml"
    )
    if not config_path.is_file():
        example = config_path.with_name("config.example.yaml")
        raise FileNotFoundError(
            f"config not found: {config_path}. "
            f"Copy {example.name} to config.yaml and set IFARM_DATASHARE_PASSWORD."
        )

    with config_path.open(encoding="utf-8") as handle:
        data: dict[str, Any] = yaml.safe_load(handle) or {}

    kafka_raw = data.get("kafka") or {}
    store_raw = data.get("store") or {}
    logging_raw = data.get("logging") or {}
    processing_raw = data.get("processing") or {}

    password = os.environ.get("IFARM_DATASHARE_PASSWORD", "").strip()
    if not password:
        raise ValueError(
            "IFARM_DATASHARE_PASSWORD is not set. "
            "Export the password iFarm sent you; do not put it in config.yaml."
        )

    store_dir = Path(store_raw.get("directory") or "./data/events")
    if not store_dir.is_absolute():
        store_dir = (config_path.parent / store_dir).resolve()

    require_approval = _read_bool_env("IFARM_REQUIRE_APPROVAL", default=True)

    approval_dir = Path(processing_raw.get("approval_directory") or "./data/approval_queue")
    if not approval_dir.is_absolute():
        approval_dir = (config_path.parent / approval_dir).resolve()

    direct_dir = Path(processing_raw.get("direct_directory") or "./data/direct_applied")
    if not direct_dir.is_absolute():
        direct_dir = (config_path.parent / direct_dir).resolve()

    failed_dir = _resolve_dir(config_path, processing_raw.get("failed_directory"), "./data/failed")
    audit_dir = _resolve_dir(config_path, processing_raw.get("audit_directory"), "./data/audit")

    records_dir = _resolve_dir(config_path, processing_raw.get("records_directory"), "./data/records")
    review_dir = _resolve_dir(config_path, processing_raw.get("review_directory"), "./data/review")

    direct_target_url = os.environ.get("IFARM_DIRECT_TARGET_URL", "").strip() or None
    direct_timeout_seconds = _read_int_env("IFARM_DIRECT_TIMEOUT_SECONDS", default=15)
    direct_bearer_token = os.environ.get("IFARM_DIRECT_BEARER_TOKEN", "").strip() or None
    direct_retry_attempts = _read_int_env("IFARM_DIRECT_RETRY_ATTEMPTS", default=3)
    registry_api = data.get("registry_api") or {}
    if registry_api.get("kebele_codes"):
        table = _resolve_dir(config_path, registry_api["kebele_codes"], "")
        if not table.is_file():
            raise FileNotFoundError(f"registry_api.kebele_codes not found: {table}")
        registry_api = {**registry_api, "kebele_codes": str(table)}

    ssl_ca_raw = str(kafka_raw.get("ssl_ca_location") or "").strip()
    ssl_ca_location: str | None = None
    if ssl_ca_raw:
        ssl_ca_path = Path(ssl_ca_raw)
        if not ssl_ca_path.is_absolute():
            ssl_ca_path = (config_path.parent / ssl_ca_path).resolve()
        if not ssl_ca_path.is_file():
            raise FileNotFoundError(
                f"kafka.ssl_ca_location not found: {ssl_ca_path}"
            )
        ssl_ca_location = str(ssl_ca_path)

    return AppConfig(
        kafka=KafkaConfig(
            bootstrap_servers=str(
                kafka_raw.get("bootstrap_servers")
                or "ifarm-staging-datashare.ati.gov.et:9094"
            ),
            security_protocol=str(kafka_raw.get("security_protocol") or "SASL_SSL"),
            sasl_mechanism=str(kafka_raw.get("sasl_mechanism") or "SCRAM-SHA-512"),
            username=str(kafka_raw.get("username") or "partner-crpswnreg"),
            password=password,
            topic=str(
                kafka_raw.get("topic") or "datashare.crpswnreg.farm-management.v1"
            ),
            group_id=str(kafka_raw.get("group_id") or "datashare.crpswnreg.intakes"),
            auto_offset_reset=str(kafka_raw.get("auto_offset_reset") or "earliest"),
            ssl_ca_location=ssl_ca_location,
        ),
        store=StoreConfig(directory=store_dir),
        log_level=str(logging_raw.get("level") or "INFO").upper(),
        require_approval=require_approval,
        approval_directory=approval_dir,
        direct_directory=direct_dir,
        direct_target_url=direct_target_url,
        direct_timeout_seconds=direct_timeout_seconds,
        direct_bearer_token=direct_bearer_token,
        direct_retry_attempts=direct_retry_attempts,
        registry_api=registry_api,
        failed_directory=failed_dir,
        audit_directory=audit_dir,
        records_directory=records_dir,
        review_directory=review_dir,
    )


def _resolve_dir(config_path: Path, raw: object, default: str) -> Path:
    path = Path(str(raw or default))
    return path if path.is_absolute() else (config_path.parent / path).resolve()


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
