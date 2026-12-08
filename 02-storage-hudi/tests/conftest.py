"""Shared pytest fixtures and Kafka test helpers for the 02-storage-hudi test suite."""

from __future__ import annotations

from typing import Sequence

import pytest
from confluent_kafka import KafkaException, Producer

from configs.spark_config import create_spark_session
from configs.storage_config import get_storage_config


def ensure_kafka_broker_available(bootstrap_servers: str, timeout: float = 10.0) -> None:
    """Verify that the configured Kafka broker responds to a metadata request."""
    probe = Producer({"bootstrap.servers": bootstrap_servers})
    try:
        metadata = probe.list_topics(timeout=timeout)
    except KafkaException as exc:
        raise RuntimeError(
            f"Kafka broker unavailable at '{bootstrap_servers}' (metadata timeout={timeout}s): {exc}"
        ) from exc

    if not metadata.brokers:
        raise RuntimeError(
            f"Kafka broker at '{bootstrap_servers}' returned no active brokers in cluster metadata."
        )


def produce_kafka_messages(
    bootstrap_servers: str,
    topic: str,
    payloads: Sequence[str],
    flush_timeout: float = 15.0,
) -> None:
    """Produce UTF-8 payloads to Kafka, capturing delivery callbacks and flush errors explicitly."""
    delivery_errors: list[str] = []

    def _on_delivery(err, msg) -> None:
        if err is not None:
            part = msg.partition() if msg is not None else "?"
            delivery_errors.append(f"topic={topic} partition={part}: {err}")

    producer = Producer({"bootstrap.servers": bootstrap_servers})
    for idx, payload in enumerate(payloads):
        try:
            producer.produce(topic, value=payload.encode("utf-8"), on_delivery=_on_delivery)
        except BufferError:
            producer.poll(1.0)
            producer.produce(topic, value=payload.encode("utf-8"), on_delivery=_on_delivery)
        except KafkaException as exc:
            raise AssertionError(
                f"Failed to enqueue message {idx} to Kafka topic '{topic}' ({bootstrap_servers}): {exc}"
            ) from exc

    remaining = producer.flush(flush_timeout)
    if delivery_errors or remaining != 0:
        details = "; ".join(delivery_errors) if delivery_errors else "no delivery callback reported before flush timeout"
        raise AssertionError(
            f"{remaining} Kafka message(s) failed to flush to '{bootstrap_servers}' "
            f"(topic='{topic}', delivery_errors=[{details}])"
        )


@pytest.fixture(scope="session")
def spark():
    """Single session-wide SparkSession loaded with both Hudi 0.15.0 and Kafka 3.5.1 JARs."""
    session = create_spark_session("il15-storage-pytest-suite", include_kafka=True)
    yield session
    session.stop()


@pytest.fixture()
def kafka_ready() -> str:
    """Ensure the configured Kafka broker is reachable before running Kafka-dependent tests."""
    bootstrap_servers = get_storage_config().kafka_bootstrap_servers
    ensure_kafka_broker_available(bootstrap_servers)
    return bootstrap_servers
