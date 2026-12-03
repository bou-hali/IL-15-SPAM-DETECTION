"""Functional and unit tests for scripts/silver_to_gold.py."""

from __future__ import annotations

import pytest
from pyspark.sql.types import DoubleType, LongType, StringType, TimestampType

from configs.spark_config import create_spark_session
from configs.storage_config import (
    BRONZE_MESSAGE_JSON_SCHEMA,
    GOLD_SCHEMA,
    get_bronze_hudi_options,
    get_storage_config,
)
from scripts.bronze_to_silver import run_bronze_to_silver
from scripts.hudi_operations import get_table_metadata, read_hudi_table, upsert_records
from scripts.silver_to_gold import compute_gold_statistics, run_silver_to_gold


def _seed_silver_via_bronze(spark, cfg, bronze_rows):
    df_b = spark.createDataFrame(bronze_rows, schema=BRONZE_MESSAGE_JSON_SCHEMA)
    upsert_records(df_b, cfg.bronze_base_path, get_bronze_hudi_options(cfg), mode="overwrite")
    run_bronze_to_silver(spark, cfg)


def test_missing_silver_raises_file_not_found(spark, tmp_path):
    """Test 1: running Gold without an initialized Silver Hudi table raises FileNotFoundError."""
    cfg = get_storage_config(str(tmp_path))
    with pytest.raises(FileNotFoundError):
        run_silver_to_gold(spark, cfg)


def test_gold_aggregations_match_manual_calculations(spark, tmp_path):
    """Tests 2-7: date/source/label_category grouping, unlabeled NULLs, counts, averages, missing fields, deterministic stat_id."""
    cfg = get_storage_config(str(tmp_path))
    # Hand-calculable dataset:
    # 2026-12-01 | sms_spam_collection | spam: len("WIN")=3, len("FREE!")=5 -> avg=4.0, miss_evt=2, miss_snd=1, miss_sub=2
    # 2026-12-01 | sms_spam_collection | ham:  len("Hello there")=11 -> avg=11.0, miss_evt=1, miss_snd=0, miss_sub=1
    #   total_messages_for_source_date for (2026-12-01, sms_spam_collection) = 3
    # 2026-12-01 | enron_email_dataset | unlabeled (NULL): len("Email 1")=7, len("Email two")=9 -> avg=8.0, miss_evt=1, miss_snd=0, miss_sub=0
    #   total_messages_for_source_date for (2026-12-01, enron_email_dataset) = 2
    # 2026-12-02 | sms_spam_collection | ham: len("Next day")=8 -> avg=8.0, miss_evt=1, miss_snd=0, miss_sub=1
    _seed_silver_via_bronze(
        spark,
        cfg,
        [
            ("g1", "sms_spam_collection", "+331", None, None, "WIN", "spam", None, "2026-12-01T10:00:00Z"),
            ("g2", "sms_spam_collection", None, None, None, "FREE!", "spam", None, "2026-12-01T10:01:00Z"),
            ("g3", "sms_spam_collection", "+332", None, None, "Hello there", "ham", None, "2026-12-01T10:02:00Z"),
            ("g4", "enron_email_dataset", "a@enron.com", "b@enron.com", "Sub1", "Email 1", None, "2001-10-01T10:00:00Z", "2026-12-01T10:03:00Z"),
            ("g5", "enron_email_dataset", "c@enron.com", "d@enron.com", "Sub2", "Email two", None, None, "2026-12-01T10:04:00Z"),
            ("g6", "sms_spam_collection", "+333", None, None, "Next day", "ham", None, "2026-12-02T09:00:00Z"),
        ],
    )

    summary = run_silver_to_gold(spark, cfg)
    assert summary == {"silver_count": 6, "gold_rows_written": 4}

    gold_rows = {r["stat_id"]: r.asDict() for r in read_hudi_table(spark, cfg.gold_base_path).collect()}
    expected_ids = {
        "2026-12-01|sms_spam_collection|spam",
        "2026-12-01|sms_spam_collection|ham",
        "2026-12-01|enron_email_dataset|unlabeled",
        "2026-12-02|sms_spam_collection|ham",
    }
    assert set(gold_rows.keys()) == expected_ids

    sms_spam = gold_rows["2026-12-01|sms_spam_collection|spam"]
    assert sms_spam["stat_date"] == "2026-12-01"
    assert sms_spam["source"] == "sms_spam_collection"
    assert sms_spam["label_category"] == "spam"
    assert sms_spam["message_count"] == 2
    assert sms_spam["total_messages_for_source_date"] == 3
    assert sms_spam["avg_text_length"] == 4.0
    assert sms_spam["missing_event_time_count"] == 2
    assert sms_spam["missing_sender_count"] == 1
    assert sms_spam["missing_subject_count"] == 2
    assert sms_spam["computed_at"] is not None

    sms_ham = gold_rows["2026-12-01|sms_spam_collection|ham"]
    assert sms_ham["message_count"] == 1
    assert sms_ham["total_messages_for_source_date"] == 3
    assert sms_ham["avg_text_length"] == 11.0

    enron = gold_rows["2026-12-01|enron_email_dataset|unlabeled"]
    assert enron["label_category"] == "unlabeled"
    assert enron["message_count"] == 2
    assert enron["total_messages_for_source_date"] == 2
    assert enron["avg_text_length"] == 8.0
    assert enron["missing_event_time_count"] == 1
    assert enron["missing_sender_count"] == 0
    assert enron["missing_subject_count"] == 0

    day2 = gold_rows["2026-12-02|sms_spam_collection|ham"]
    assert day2["message_count"] == 1
    assert day2["total_messages_for_source_date"] == 1
    assert day2["avg_text_length"] == 8.0


def test_deterministic_stat_id_and_idempotent_upsert_replay(spark, tmp_path):
    """Tests 7 & 8: stat_id is deterministic, re-runs are idempotent, new Silver messages update existing buckets."""
    cfg = get_storage_config(str(tmp_path))
    _seed_silver_via_bronze(
        spark,
        cfg,
        [
            ("i1", "sms_spam_collection", "+331", None, None, "abcd", "ham", None, "2026-12-01T10:00:00Z"),
        ],
    )

    run_silver_to_gold(spark, cfg)
    run_silver_to_gold(spark, cfg)  # Idempotent replay

    gold_1 = read_hudi_table(spark, cfg.gold_base_path).collect()
    assert len(gold_1) == 1
    assert gold_1[0]["stat_id"] == "2026-12-01|sms_spam_collection|ham"
    assert gold_1[0]["message_count"] == 1
    assert gold_1[0]["avg_text_length"] == 4.0

    # Add another ham message for the same date and source -> UPSERT updates existing stat_id row
    df_more = spark.createDataFrame(
        [("i2", "sms_spam_collection", "+332", None, None, "abcdefgh", "ham", None, "2026-12-01T11:00:00Z")],
        schema=BRONZE_MESSAGE_JSON_SCHEMA,
    )
    upsert_records(df_more, cfg.bronze_base_path, get_bronze_hudi_options(cfg), mode="append")
    run_bronze_to_silver(spark, cfg)
    run_silver_to_gold(spark, cfg)

    gold_2 = read_hudi_table(spark, cfg.gold_base_path).collect()
    assert len(gold_2) == 1
    assert gold_2[0]["stat_id"] == "2026-12-01|sms_spam_collection|ham"
    assert gold_2[0]["message_count"] == 2
    assert gold_2[0]["avg_text_length"] == 6.0  # (4 + 8) / 2

    # Direct compute_gold_statistics determinism check
    silver_df = read_hudi_table(spark, cfg.silver_base_path)
    ids_a = [r["stat_id"] for r in compute_gold_statistics(silver_df).collect()]
    ids_b = [r["stat_id"] for r in compute_gold_statistics(silver_df).collect()]
    assert ids_a == ids_b == ["2026-12-01|sms_spam_collection|ham"]


def test_gold_schema_metadata_and_isolation(spark, tmp_path):
    """Tests 9 & 10: verify exact GOLD_SCHEMA types, Hudi metadata options, and tmp_path isolation."""
    cfg = get_storage_config(str(tmp_path))
    assert str(tmp_path) in cfg.gold_base_path

    _seed_silver_via_bronze(
        spark,
        cfg,
        [
            ("m1", "enron_email_dataset", "a@enron.com", "b@enron.com", "Sub", "Hello", None, None, "2026-12-01T10:00:00Z"),
        ],
    )
    run_silver_to_gold(spark, cfg)

    gold_df = read_hudi_table(spark, cfg.gold_base_path)
    actual_types = {f.name: type(f.dataType) for f in gold_df.schema.fields if not f.name.startswith("_hoodie_")}
    expected_types = {f.name: type(f.dataType) for f in GOLD_SCHEMA.fields}

    assert set(actual_types.keys()) == set(expected_types.keys())
    assert actual_types["stat_id"] is StringType
    assert actual_types["stat_date"] is StringType
    assert actual_types["source"] is StringType
    assert actual_types["label_category"] is StringType
    assert actual_types["message_count"] is LongType
    assert actual_types["total_messages_for_source_date"] is LongType
    assert actual_types["avg_text_length"] is DoubleType
    assert actual_types["missing_event_time_count"] is LongType
    assert actual_types["missing_sender_count"] is LongType
    assert actual_types["missing_subject_count"] is LongType
    assert actual_types["computed_at"] is TimestampType

    meta = get_table_metadata(cfg.gold_base_path)
    assert meta["table_name"] == "gold_message_statistics"
    assert meta["table_type"] == "COPY_ON_WRITE"
    assert meta["base_file_format"] == "PARQUET"
    assert meta["record_key_fields"] == "stat_id"
    assert meta["partition_fields"] == "source"
    assert meta["precombine_field"] == "computed_at"
