"""Functional and integration tests for scripts/kafka_to_bronze.py."""

from __future__ import annotations

import json
import os
import uuid
from dataclasses import replace
from pathlib import Path

import pytest
from confluent_kafka import Producer
from pyspark.sql import Row

from configs.spark_config import create_spark_session
from configs.storage_config import get_storage_config
from scripts.hudi_operations import read_hudi_table
from scripts.kafka_to_bronze import (
    run_kafka_to_bronze,
    split_valid_and_invalid_bronze,
)


def _produce_messages(bootstrap_servers: str, topic: str, payloads: list[str]) -> None:
    producer = Producer({"bootstrap.servers": bootstrap_servers})
    for idx, payload in enumerate(payloads):
        producer.produce(topic, value=payload.encode("utf-8"))
    remaining = producer.flush(15)
    assert remaining == 0, f"{remaining} Kafka message(s) failed to flush"


def test_split_valid_and_invalid_bronze_unit(spark):
    """Unit test: schema validation and error_reason classification."""
    raw_rows = [
        Row(
            kafka_topic="messages",
            kafka_partition=0,
            offset_val=1,
            raw_payload=json.dumps(
                {
                    "message_id": "u-1",
                    "source": "sms_spam_collection",
                    "sender": "+331",
                    "recipient": None,
                    "subject": None,
                    "text": "WIN free ticket",
                    "label": "spam",
                    "event_time": None,
                    "ingestion_time": "2026-12-01T10:00:00Z",
                }
            ),
        ),
        Row(
            kafka_topic="messages",
            kafka_partition=0,
            offset_val=2,
            raw_payload=json.dumps(
                {
                    "message_id": "u-2",
                    "source": "enron_email_dataset",
                    "sender": "a@enron.com",
                    "recipient": "b@enron.com",
                    "subject": "Meeting",
                    "text": "See agenda attached",
                    "label": None,
                    "event_time": "2001-10-16T14:32:00Z",
                    "ingestion_time": "2026-12-01T10:01:00Z",
                }
            ),
        ),
        Row(kafka_topic="messages", kafka_partition=0, offset_val=3, raw_payload="   "),
        Row(kafka_topic="messages", kafka_partition=0, offset_val=4, raw_payload="{bad-json"),
        Row(
            kafka_topic="messages",
            kafka_partition=0,
            offset_val=5,
            raw_payload=json.dumps({"source": "sms_spam_collection", "text": "no id", "ingestion_time": "2026-12-01T10:00:00Z"}),
        ),
        Row(
            kafka_topic="messages",
            kafka_partition=0,
            offset_val=6,
            raw_payload=json.dumps({"message_id": "u-6", "source": "whatsapp", "text": "bad src", "ingestion_time": "2026-12-01T10:00:00Z"}),
        ),
        Row(
            kafka_topic="messages",
            kafka_partition=0,
            offset_val=7,
            raw_payload=json.dumps({"message_id": "u-7", "source": "sms_spam_collection", "text": "  ", "ingestion_time": "2026-12-01T10:00:00Z"}),
        ),
        Row(
            kafka_topic="messages",
            kafka_partition=0,
            offset_val=8,
            raw_payload=json.dumps({"message_id": "u-8", "source": "sms_spam_collection", "text": "missing ts"}),
        ),
    ]
    raw_df = spark.createDataFrame(raw_rows).withColumnRenamed("offset_val", "kafka_offset")
    valid_df, invalid_df = split_valid_and_invalid_bronze(raw_df)

    valid_ids = sorted(r["message_id"] for r in valid_df.collect())
    assert valid_ids == ["u-1", "u-2"]

    reasons = sorted(r["error_reason"] for r in invalid_df.collect())
    assert reasons == [
        "EMPTY_PAYLOAD",
        "INVALID_OR_MISSING_SOURCE",
        "MALFORMED_JSON",
        "MISSING_INGESTION_TIME",
        "MISSING_MESSAGE_ID",
        "MISSING_TEXT",
    ]


def test_kafka_to_bronze_streaming_valid_and_dlq(spark, tmp_path):
    """Integration test: real Kafka -> Bronze Hudi upsert, metadata, deduplication, and DLQ."""
    topic = f"test_messages_{uuid.uuid4().hex[:8]}"
    cfg = replace(get_storage_config(str(tmp_path)), kafka_topic_messages=topic)

    payloads = [
        json.dumps(
            {
                "message_id": "k-1",
                "source": "sms_spam_collection",
                "sender": "+331",
                "recipient": None,
                "subject": None,
                "text": "WIN prize v1",
                "label": "spam",
                "event_time": None,
                "ingestion_time": "2026-12-01T10:00:00Z",
            }
        ),
        json.dumps(
            {
                "message_id": "k-1",
                "source": "sms_spam_collection",
                "sender": "+331",
                "recipient": None,
                "subject": None,
                "text": "WIN prize v2",
                "label": "spam",
                "event_time": None,
                "ingestion_time": "2026-12-01T10:05:00Z",
            }
        ),
        json.dumps(
            {
                "message_id": "k-2",
                "source": "sms_spam_collection",
                "sender": "Alice",
                "recipient": None,
                "subject": None,
                "text": "See you at 5",
                "label": "ham",
                "event_time": None,
                "ingestion_time": "2026-12-01T10:01:00Z",
            }
        ),
        json.dumps(
            {
                "message_id": "k-3",
                "source": "enron_email_dataset",
                "sender": "a@enron.com",
                "recipient": "b@enron.com",
                "subject": "Q4",
                "text": "Attached report",
                "label": None,
                "event_time": "2001-10-16T14:32:00Z",
                "ingestion_time": "2026-12-01T10:02:00Z",
            }
        ),
        "{bad-json",
        json.dumps({"message_id": "bad-src", "source": "telegram", "text": "wrong", "ingestion_time": "2026-12-01T10:04:00Z"}),
    ]
    _produce_messages(cfg.kafka_bootstrap_servers, topic, payloads)

    run_kafka_to_bronze(spark, cfg, available_now=True)

    bronze_rows = {r["message_id"]: r.asDict() for r in read_hudi_table(spark, cfg.bronze_base_path).collect()}
    assert set(bronze_rows.keys()) == {"k-1", "k-2", "k-3"}
    assert bronze_rows["k-1"]["text"] == "WIN prize v2"
    assert bronze_rows["k-3"]["label"] is None
    assert bronze_rows["k-1"]["kafka_topic"] == topic
    assert bronze_rows["k-1"]["kafka_partition"] == 0
    assert bronze_rows["k-1"]["kafka_offset"] is not None
    assert bronze_rows["k-1"]["raw_payload"] is not None
    assert bronze_rows["k-1"]["bronze_ingested_at"] is not None

    dlq_rows = spark.read.json(f"{cfg.dlq_bronze_path}/batch_0").collect()
    assert sorted(r["error_reason"] for r in dlq_rows) == ["INVALID_OR_MISSING_SOURCE", "MALFORMED_JSON"]


def test_kafka_to_bronze_checkpoint_recovery_and_fault_idempotence(spark, tmp_path):
    """Integration test: crash after Hudi commit and before Spark commit recovers idempotently."""
    topic = f"test_recovery_{uuid.uuid4().hex[:8]}"
    cfg = replace(get_storage_config(str(tmp_path)), kafka_topic_messages=topic)
    commits_dir = Path(cfg.checkpoint_bronze_path) / "commits"

    # Batch 0: initial healthy batch
    _produce_messages(
        cfg.kafka_bootstrap_servers,
        topic,
        [
            json.dumps(
                {
                    "message_id": "r-1",
                    "source": "sms_spam_collection",
                    "sender": "Bob",
                    "recipient": None,
                    "subject": None,
                    "text": "Initial message",
                    "label": "ham",
                    "event_time": None,
                    "ingestion_time": "2026-12-01T10:00:00Z",
                }
            )
        ],
    )
    run_kafka_to_bronze(spark, cfg, available_now=True)
    assert [f for f in sorted(os.listdir(commits_dir)) if not f.startswith(".")] == ["0"]

    # Batch 1: simulate crash right after Hudi commit and before Spark checkpoint commit
    _produce_messages(
        cfg.kafka_bootstrap_servers,
        topic,
        [
            json.dumps(
                {
                    "message_id": "r-2",
                    "source": "enron_email_dataset",
                    "sender": "x@enron.com",
                    "recipient": "y@enron.com",
                    "subject": "Recovery",
                    "text": "Should not duplicate on replay",
                    "label": None,
                    "event_time": None,
                    "ingestion_time": "2026-12-01T10:10:00Z",
                }
            ),
            "{corrupt-batch-1",
        ],
    )

    def _simulate_crash(batch_id: int) -> None:
        raise RuntimeError(f"Simulated crash after Hudi write on batch {batch_id}")

    with pytest.raises(Exception):
        run_kafka_to_bronze(spark, cfg, available_now=True, on_after_hudi_write=_simulate_crash)

    # Hudi already persisted r-2, while Spark checkpoint still only committed batch 0
    assert read_hudi_table(spark, cfg.bronze_base_path).count() == 2
    assert [f for f in sorted(os.listdir(commits_dir)) if not f.startswith(".")] == ["0"]

    # Clean restart: Spark replays batch 1 -> Hudi and DLQ remain duplicate-free
    run_kafka_to_bronze(spark, cfg, available_now=True)
    assert read_hudi_table(spark, cfg.bronze_base_path).count() == 2
    assert [f for f in sorted(os.listdir(commits_dir)) if not f.startswith(".")] == ["0", "1"]
    assert spark.read.json(f"{cfg.dlq_bronze_path}/batch_1").count() == 1

    # Batch 2 after recovery: continues seamlessly from checkpoint offset
    _produce_messages(
        cfg.kafka_bootstrap_servers,
        topic,
        [
            json.dumps(
                {
                    "message_id": "r-3",
                    "source": "sms_spam_collection",
                    "sender": "Eve",
                    "recipient": None,
                    "subject": None,
                    "text": "Post-recovery message",
                    "label": "ham",
                    "event_time": None,
                    "ingestion_time": "2026-12-01T10:20:00Z",
                }
            )
        ],
    )
    run_kafka_to_bronze(spark, cfg, available_now=True)
    assert read_hudi_table(spark, cfg.bronze_base_path).count() == 3
    assert [f for f in sorted(os.listdir(commits_dir)) if not f.startswith(".")] == ["0", "1", "2"]
