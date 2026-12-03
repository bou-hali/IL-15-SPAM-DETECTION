"""Integration & contract tests for inter-module interfaces (01, 03, 04) and global uniqueness."""

from __future__ import annotations

import json
import uuid
from dataclasses import replace
from pathlib import Path

import jsonschema
import pytest
from confluent_kafka import Producer

from configs.spark_config import create_spark_session
from configs.storage_config import (
    BRONZE_MESSAGE_JSON_SCHEMA,
    get_bronze_hudi_options,
    get_storage_config,
)
from scripts.bronze_to_silver import run_bronze_to_silver
from scripts.hudi_operations import read_hudi_table, upsert_records
from scripts.kafka_to_bronze import run_kafka_to_bronze
from scripts.silver_to_gold import run_silver_to_gold
from scripts.validate_storage import validate_all_layers

SCHEMA_PATH = Path("/workspace/docs/schemas/message_schema.json")
if not SCHEMA_PATH.exists():
    SCHEMA_PATH = Path(__file__).resolve().parents[2] / "docs" / "schemas" / "message_schema.json"


def test_global_simple_index_enforces_cross_partition_uniqueness(spark, tmp_path):
    """Same message_id arriving with two different sources updates partition instead of duplicating."""
    cfg = get_storage_config(str(tmp_path))
    opts = get_bronze_hudi_options(cfg, operation="upsert")

    df1 = spark.createDataFrame(
        [("cross-1", "enron_email_dataset", "a@enron.com", "b@enron.com", "Sub", "initial", None, None, "2026-12-01T10:00:00Z")],
        schema=BRONZE_MESSAGE_JSON_SCHEMA,
    )
    upsert_records(df1, cfg.bronze_base_path, opts, mode="overwrite")

    df2 = spark.createDataFrame(
        [("cross-1", "sms_spam_collection", "+331", None, None, "moved source", "ham", None, "2026-12-01T10:05:00Z")],
        schema=BRONZE_MESSAGE_JSON_SCHEMA,
    )
    upsert_records(df2, cfg.bronze_base_path, opts, mode="append")

    rows = read_hudi_table(spark, cfg.bronze_base_path).collect()
    assert len(rows) == 1
    assert rows[0]["message_id"] == "cross-1"
    assert rows[0]["source"] == "sms_spam_collection"
    assert rows[0]["text"] == "moved source"


def test_end_to_end_interfaces_with_modules_01_03_04(spark, tmp_path):
    """Verify contract with Module 01 JSON Schema, Module 03 ML filtering, and Module 04 Gold KPIs."""
    assert SCHEMA_PATH.is_file(), f"Shared schema missing at {SCHEMA_PATH}"
    shared_schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))

    # Contract messages aligned with Module 01 (SMS Spam Collection + Enron Email Dataset)
    contract_messages = [
        {
            "message_id": str(uuid.uuid4()),
            "source": "sms_spam_collection",
            "sender": "+447808722275",
            "recipient": None,
            "subject": None,
            "text": "URGENT! You have won a FREE prize!",
            "label": "spam",
            "event_time": None,
            "ingestion_time": "2026-12-01T10:00:00Z",
        },
        {
            "message_id": str(uuid.uuid4()),
            "source": "sms_spam_collection",
            "sender": "Alice",
            "recipient": None,
            "subject": None,
            "text": "Are we still meeting at 4pm?",
            "label": "ham",
            "event_time": None,
            "ingestion_time": "2026-12-01T10:01:00Z",
        },
        {
            "message_id": str(uuid.uuid4()),
            "source": "enron_email_dataset",
            "sender": "phillip.allen@enron.com",
            "recipient": "ina.rangel@enron.com",
            "subject": "West Power Trading Schedule",
            "text": "Please find attached the latest schedule.",
            "label": None,
            "event_time": "2001-10-16T14:32:00Z",
            "ingestion_time": "2026-12-01T10:02:00Z",
        },
    ]

    # Interface check 1 (Module 01): every message strictly validates against docs/schemas/message_schema.json
    for msg in contract_messages:
        jsonschema.validate(instance=msg, schema=shared_schema)

    topic = f"interface_messages_{uuid.uuid4().hex[:8]}"
    cfg = replace(get_storage_config(str(tmp_path)), kafka_topic_messages=topic)

    producer = Producer({"bootstrap.servers": cfg.kafka_bootstrap_servers})
    for msg in contract_messages:
        producer.produce(topic, value=json.dumps(msg).encode("utf-8"))
    assert producer.flush(15) == 0

    # Full Medallion execution: Kafka -> Bronze -> Silver -> Gold -> Validate
    run_kafka_to_bronze(spark, cfg, available_now=True)
    run_bronze_to_silver(spark, cfg)
    run_silver_to_gold(spark, cfg)
    report = validate_all_layers(spark, cfg, require_all_layers=True)
    assert report["status"] == "PASS"

    # Interface check 2 (Module 03 - Spark ML): training subset where label IS NOT NULL
    silver_df = read_hudi_table(spark, cfg.silver_base_path)
    ml_training_df = silver_df.filter("is_labeled = true AND label IS NOT NULL")
    assert ml_training_df.count() == 2
    assert {r["label"] for r in ml_training_df.select("label").collect()} == {"spam", "ham"}

    # Interface check 3 (Module 04 - Superset / Airflow): Gold statistics distinguish unlabeled emails cleanly
    gold_df = read_hudi_table(spark, cfg.gold_base_path)
    categories = {r["label_category"]: r["message_count"] for r in gold_df.collect()}
    assert categories == {"spam": 1, "ham": 1, "unlabeled": 1}
