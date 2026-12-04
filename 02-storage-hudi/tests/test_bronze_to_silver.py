"""Comprehensive functional and unit tests for scripts/bronze_to_silver.py."""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql.types import BooleanType, DateType, IntegerType, StringType, TimestampType

from configs.spark_config import create_spark_session
from configs.storage_config import (
    BRONZE_MESSAGE_JSON_SCHEMA,
    SILVER_SCHEMA,
    get_bronze_hudi_options,
    get_storage_config,
)
from scripts.bronze_to_silver import run_bronze_to_silver, transform_bronze_to_silver
from scripts.hudi_operations import read_hudi_table, upsert_records


def _seed_bronze(spark, cfg, rows):
    df = spark.createDataFrame(rows, schema=BRONZE_MESSAGE_JSON_SCHEMA)
    upsert_records(df, cfg.bronze_base_path, get_bronze_hudi_options(cfg), mode="overwrite")


def test_missing_bronze_raises_file_not_found(spark, tmp_path):
    """Test 1: reading missing Bronze table raises FileNotFoundError."""
    cfg = get_storage_config(str(tmp_path))
    with pytest.raises(FileNotFoundError):
        run_bronze_to_silver(spark, cfg)


def test_optional_fields_cleaning_and_whitespace_normalization(spark, tmp_path):
    """Test 2: trim strings, convert empty optional fields to NULL, normalize text & source."""
    cfg = get_storage_config(str(tmp_path))
    _seed_bronze(
        spark,
        cfg,
        [
            (" s-1 ", "  SMS_SPAM_COLLECTION ", " +33600 ", "   ", "", "  Hello   world \n\t now!  ", " SPAM ", None, "2026-12-01T10:00:00Z"),
        ],
    )

    summary = run_bronze_to_silver(spark, cfg)
    assert summary["silver_written"] == 1

    row = read_hudi_table(spark, cfg.silver_base_path).collect()[0].asDict()
    assert row["message_id"] == "s-1"
    assert row["source"] == "sms_spam_collection"
    assert row["sender"] == "+33600"
    assert row["recipient"] is None
    assert row["subject"] is None
    assert row["text"] == "Hello world now!"
    assert row["text_length"] == len("Hello world now!")
    assert row["label"] == "spam"
    assert row["is_labeled"] is True


def test_valid_and_invalid_dates_handling(spark, tmp_path):
    """Test 3: valid ISO dates parsed; invalid event_time -> NULL; invalid ingestion_time -> DLQ."""
    cfg = get_storage_config(str(tmp_path))
    _seed_bronze(
        spark,
        cfg,
        [
            ("d-valid", "enron_email_dataset", "a@enron.com", "b@enron.com", "Sub", "Valid dates", None, "2001-10-16T14:32:00Z", "2026-12-01T10:00:00Z"),
            ("d-bad-evt", "enron_email_dataset", "a@enron.com", None, "Sub", "Bad event_time kept", None, "not-a-date", "2026-12-01T10:05:00Z"),
            ("d-bad-ing", "sms_spam_collection", None, None, None, "Bad ingestion_time rejected", "ham", None, "not-a-timestamp"),
        ],
    )

    summary = run_bronze_to_silver(spark, cfg)
    assert summary["silver_written"] == 2
    assert summary["dlq_count"] == 1

    silver = {r["message_id"]: r.asDict() for r in read_hudi_table(spark, cfg.silver_base_path).collect()}
    assert silver["d-valid"]["event_time"] is not None
    assert silver["d-valid"]["ingestion_time"] is not None
    assert str(silver["d-valid"]["ingestion_date"]) == "2026-12-01"
    assert silver["d-bad-evt"]["event_time"] is None
    assert "d-bad-ing" not in silver


def test_intra_batch_deduplication_by_message_id_and_ingestion_time(spark):
    """Test 4: deduplication keeps the latest ingestion_time for the same message_id."""
    bronze_df = spark.createDataFrame(
        [
            ("dup-1", "sms_spam_collection", "+331", None, None, "old version", "ham", None, "2026-12-01T09:00:00Z"),
            (" dup-1 ", "sms_spam_collection", "+331", None, None, "latest version", "spam", None, "2026-12-01T12:00:00Z"),
        ],
        schema=BRONZE_MESSAGE_JSON_SCHEMA,
    )
    silver_df, invalid_df = transform_bronze_to_silver(bronze_df)
    assert invalid_df.count() == 0
    rows = silver_df.collect()
    assert len(rows) == 1
    assert rows[0]["message_id"] == "dup-1"
    assert rows[0]["text"] == "latest version"
    assert rows[0]["label"] == "spam"


def test_null_and_unknown_labels_never_invented(spark, tmp_path):
    """Test 5: NULL and unknown labels remain NULL with is_labeled=False."""
    cfg = get_storage_config(str(tmp_path))
    _seed_bronze(
        spark,
        cfg,
        [
            ("l-null", "enron_email_dataset", "a@enron.com", None, "Hi", "Enron unlabeled", None, None, "2026-12-01T10:00:00Z"),
            ("l-empty", "enron_email_dataset", "a@enron.com", None, "Hi", "Empty label", "   ", None, "2026-12-01T10:01:00Z"),
            ("l-unk", "enron_email_dataset", "a@enron.com", None, "Hi", "Unknown label", "phishing", None, "2026-12-01T10:02:00Z"),
            ("l-ham", "sms_spam_collection", "+331", None, None, "Real ham", "HAM", None, "2026-12-01T10:03:00Z"),
        ],
    )

    run_bronze_to_silver(spark, cfg)
    silver = {r["message_id"]: r.asDict() for r in read_hudi_table(spark, cfg.silver_base_path).collect()}
    for mid in ("l-null", "l-empty", "l-unk"):
        assert silver[mid]["label"] is None
        assert silver[mid]["is_labeled"] is False
    assert silver["l-ham"]["label"] == "ham"
    assert silver["l-ham"]["is_labeled"] is True


def test_invalid_records_routed_to_silver_dlq(spark, tmp_path):
    """Test 6: invalid mandatory fields are routed to dlq/silver/ with exact reasons."""
    cfg = get_storage_config(str(tmp_path))
    _seed_bronze(
        spark,
        cfg,
        [
            ("   ", "sms_spam_collection", None, None, None, "Empty id", "ham", None, "2026-12-01T10:00:00Z"),
            ("inv-src", "whatsapp", None, None, None, "Bad source", "ham", None, "2026-12-01T10:00:00Z"),
            ("inv-txt", "sms_spam_collection", None, None, None, "   \n\t ", "ham", None, "2026-12-01T10:00:00Z"),
            ("inv-ts", "sms_spam_collection", None, None, None, "Bad ts", "ham", None, "invalid-date"),
        ],
    )

    summary = run_bronze_to_silver(spark, cfg)
    assert summary["silver_written"] == 0
    assert summary["dlq_count"] == 4

    dlq_dirs = list(Path(cfg.dlq_silver_path).glob("run_*"))
    assert len(dlq_dirs) == 1
    reasons = sorted(r["error_reason"] for r in spark.read.json(str(dlq_dirs[0])).collect())
    assert reasons == [
        "EMPTY_TEXT_AFTER_CLEANING",
        "INVALID_INGESTION_TIME",
        "INVALID_OR_MISSING_SOURCE",
        "MISSING_OR_EMPTY_MESSAGE_ID",
    ]


def test_silver_upsert_updates_and_idempotent_replay(spark, tmp_path):
    """Tests 7 & 8: Silver UPSERT updates newer records, ignores stale ones, and replays idempotently."""
    cfg = get_storage_config(str(tmp_path))
    _seed_bronze(
        spark,
        cfg,
        [
            ("u-1", "sms_spam_collection", "+331", None, None, "v1 text", "ham", None, "2026-12-01T10:00:00Z"),
        ],
    )
    run_bronze_to_silver(spark, cfg)

    # Idempotent replay on unchanged Bronze
    run_bronze_to_silver(spark, cfg)
    rows_replay = read_hudi_table(spark, cfg.silver_base_path).collect()
    assert len(rows_replay) == 1
    assert rows_replay[0]["text"] == "v1 text"

    # Update u-1 in Bronze with newer ingestion_time -> Silver updates
    df_newer = spark.createDataFrame(
        [("u-1", "sms_spam_collection", "+331", None, None, "v2 updated", "spam", None, "2026-12-01T11:00:00Z")],
        schema=BRONZE_MESSAGE_JSON_SCHEMA,
    )
    upsert_records(df_newer, cfg.bronze_base_path, get_bronze_hudi_options(cfg), mode="append")
    run_bronze_to_silver(spark, cfg)

    rows_updated = read_hudi_table(spark, cfg.silver_base_path).collect()
    assert len(rows_updated) == 1
    assert rows_updated[0]["text"] == "v2 updated"
    assert rows_updated[0]["label"] == "spam"


def test_silver_schema_types_and_isolation(spark, tmp_path):
    """Tests 9 & 10: verify exact SILVER_SCHEMA column types and tmp_path isolation."""
    cfg = get_storage_config(str(tmp_path))
    assert str(tmp_path) in cfg.silver_base_path
    assert str(tmp_path) in cfg.dlq_silver_path

    _seed_bronze(
        spark,
        cfg,
        [
            ("sch-1", "sms_spam_collection", "+331", None, None, "Schema check", "ham", None, "2026-12-01T10:00:00Z"),
        ],
    )
    run_bronze_to_silver(spark, cfg)

    silver_df = read_hudi_table(spark, cfg.silver_base_path)
    actual_types = {f.name: type(f.dataType) for f in silver_df.schema.fields if not f.name.startswith("_hoodie_")}
    expected_types = {f.name: type(f.dataType) for f in SILVER_SCHEMA.fields}

    assert set(actual_types.keys()) == set(expected_types.keys())
    assert actual_types["text_length"] is IntegerType
    assert actual_types["is_labeled"] is BooleanType
    assert actual_types["event_time"] is TimestampType
    assert actual_types["ingestion_time"] is TimestampType
    assert actual_types["ingestion_date"] is DateType
    assert actual_types["silver_processed_at"] is TimestampType
    assert actual_types["message_id"] is StringType
