from __future__ import annotations
import os
from dataclasses import dataclass
from typing import Tuple
from dotenv import load_dotenv
from pathlib import Path

MODULE_ROOT = Path(__file__).resolve().parent.parent
REPO_ROOT = MODULE_ROOT.parent

_root_env = REPO_ROOT / ".env"
if _root_env.exists():
    load_dotenv(dotenv_path=_root_env, override=False)

VALID_SOURCES: Tuple[str, ...] = ("sms_spam_collection", "enron_email_dataset")
VALID_LABELS: Tuple[str, ...] = ("spam", "ham")

DEFAULT_SMS_PATH = str(MODULE_ROOT / "datasets" / "spam.csv")
DEFAULT_ENRON_PATH = str(MODULE_ROOT / "datasets" / "emails.csv")


def is_running_in_docker() -> bool:
    return Path("/.dockerenv").exists() or os.getenv("RUNNING_IN_DOCKER", "").lower() in {
        "1",
        "true",
        "yes",
    }


def resolve_kafka_bootstrap_servers(in_docker: bool | None = None) -> str:
    docker_env = is_running_in_docker() if in_docker is None else in_docker
    if docker_env:
        return (
            os.getenv("KAFKA_INTERNAL_BROKER")
            or os.getenv("KAFKA_BOOTSTRAP_SERVERS")
            or os.getenv("KAFKA_BROKER")
            or "kafka:29092"
        )
    return (
        os.getenv("KAFKA_BOOTSTRAP_SERVERS")
        or os.getenv("KAFKA_BROKER")
        or "localhost:9092"
    )


def resolve_message_schema_path() -> Path:
    container_path = Path("/workspace/docs/schemas/message_schema.json")
    if container_path.is_file():
        return container_path
    return REPO_ROOT / "docs" / "schemas" / "message_schema.json"


def _parse_limit() -> int | None:
    raw = os.getenv("INGESTION_LIMIT", "").strip()
    if not raw or raw == "0":
        return None
    return int(raw)


@dataclass(frozen=True)
class IngestionConfig:
    kafka_bootstrap_servers: str
    kafka_topic_messages: str
    kafka_acks: str
    kafka_enable_idempotence: bool
    kafka_retries: int
    kafka_flush_timeout_seconds: float
    kafka_topic_partitions: int
    kafka_topic_replication_factor: int
    sms_path: str
    enron_path: str
    dlq_dir: str
    logs_dir: str
    schema_path: str
    ingestion_limit: int | None


def get_ingestion_config(
    bootstrap_servers_override: str | None = None,
    topic_override: str | None = None,
    dlq_dir_override: str | None = None,
) -> IngestionConfig:
    return IngestionConfig(
        kafka_bootstrap_servers=bootstrap_servers_override or resolve_kafka_bootstrap_servers(),
        kafka_topic_messages=topic_override or os.getenv("KAFKA_TOPIC_MESSAGES", "messages"),
        kafka_acks=os.getenv("KAFKA_PRODUCER_ACKS", "all"),
        kafka_enable_idempotence=os.getenv("KAFKA_PRODUCER_IDEMPOTENCE", "true").lower()
        in {"1", "true", "yes"},
        kafka_retries=int(os.getenv("KAFKA_PRODUCER_RETRIES", "5")),
        kafka_flush_timeout_seconds=float(os.getenv("KAFKA_FLUSH_TIMEOUT_SECONDS", "30.0")),
        kafka_topic_partitions=int(os.getenv("KAFKA_TOPIC_PARTITIONS", "1")),
        kafka_topic_replication_factor=int(os.getenv("KAFKA_TOPIC_REPLICATION_FACTOR", "1")),
        sms_path=os.getenv("INGESTION_SMS_PATH", DEFAULT_SMS_PATH),
        enron_path=os.getenv("INGESTION_ENRON_PATH", DEFAULT_ENRON_PATH),
        dlq_dir=dlq_dir_override or os.getenv("INGESTION_DLQ_DIR", str(MODULE_ROOT / "dlq" / "ingestion")),
        logs_dir=os.getenv("INGESTION_LOGS_DIR", str(MODULE_ROOT / "logs")),
        schema_path=str(resolve_message_schema_path()),
        ingestion_limit=_parse_limit(),
    )