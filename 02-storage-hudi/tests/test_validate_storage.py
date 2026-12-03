"""Tests for scripts/validate_storage.py covering valid pipelines and injected anomalies."""

from __future__ import annotations

import sys
from datetime import date, datetime, timedelta, timezone

import pytest

from configs.spark_config import create_spark_session
from configs.storage_config import (
    BRONZE_MESSAGE_JSON_SCHEMA,
    GOLD_SCHEMA,
    SILVER_SCHEMA,
    get_bronze_hudi_options,
    get_gold_hudi_options,
    get_silver_hudi_options,
    get_storage_config,
)
from scripts import validate_storage
from scripts.bronze_to_silver import run_bronze_to_silver
from scripts.hudi_operations import insert_records, upsert_records
from scripts.silver_to_gold import run_silver_to_gold
from scripts.validate_storage import validate_all_layers


def _build_valid_pipeline(spark, cfg):
    """Create valid Bronze (4 rows, 1 rejected by Silver), Silver (3 rows), and Gold (2 rows)."""
    bronze_rows = [
        ("v1", "sms_spam_collection", "+331", None, None, "WIN free", "spam", None, "2026-12-01T10:00:00Z"),
        ("v2", "sms_spam_collection", "+332", None, None, "Hello", "ham", None, "2026-12-01T10:01:00Z"),
        ("v3", "enron_email_dataset", "a@enron.com", "b@enron.com", "Q4", "Report", None, "2001-10-16T14:32:00Z", "2026-12-01T10:02:00Z"),
        ("v4-bad", "enron_email_dataset", "c@enron.com", None, None, "Bad ts", None, None, "not-a-ts"),
    ]
    df_b = spark.createDataFrame(bronze_rows, schema=BRONZE_MESSAGE_JSON_SCHEMA)
    upsert_records(df_b, cfg.bronze_base_path, get_bronze_hudi_options(cfg), mode="overwrite")
    run_bronze_to_silver(spark, cfg)
    run_silver_to_gold(spark, cfg)


def _check_by_name(report, name):
    return next(c for c in report["checks"] if c["name"] == name)


def test_missing_tables_fail_when_required(spark, tmp_path):
    """Missing Bronze/Silver/Gold tables produce FAIL status and anomalies."""
    cfg = get_storage_config(str(tmp_path))
    report = validate_all_layers(spark, cfg, require_all_layers=True)

    assert report["status"] == "FAIL"
    assert report["summary"]["failed_checks"] == 3
    assert {a["check"] for a in report["anomalies"]} == {
        "bronze_table_exists",
        "silver_table_exists",
        "gold_table_exists",
    }


def test_valid_medallion_pipeline_passes_with_different_layer_counts(spark, tmp_path):
    """Valid pipeline passes even though Bronze (4) != Silver (3) != Gold (3 aggregate rows)."""
    cfg = get_storage_config(str(tmp_path))
    _build_valid_pipeline(spark, cfg)

    report = validate_all_layers(spark, cfg, require_all_layers=True)

    assert report["status"] == "PASS"
    assert report["anomalies"] == []
    assert report["summary"]["row_counts"] == {"bronze": 4, "silver": 3, "gold": 3}
    assert all(c["status"] == "PASS" for c in report["checks"])
    assert _check_by_name(report, "gold_matches_silver_breakdown")["status"] == "PASS"
    assert report["dlq"]["silver_rejected"] == 1


def test_detects_duplicate_message_ids_in_bronze(spark, tmp_path):
    """Two separate Hudi insert commits with same message_id trigger bronze_unique_message_id FAIL."""
    cfg = get_storage_config(str(tmp_path))
    _build_valid_pipeline(spark, cfg)

    # Inject duplicate 'v1' via Hudi 'insert' (insert does not deduplicate across commits)
    dup_df = spark.createDataFrame(
        [("v1", "sms_spam_collection", "+331", None, None, "DUPLICATE", "spam", None, "2026-12-01T10:00:00Z")],
        schema=BRONZE_MESSAGE_JSON_SCHEMA,
    )
    opts = get_bronze_hudi_options(cfg, operation="insert")
    opts["hoodie.combine.before.insert"] = "false"
    insert_records(dup_df, cfg.bronze_base_path, opts, mode="append")

    report = validate_all_layers(spark, cfg, require_all_layers=True)
    assert report["status"] == "FAIL"
    chk = _check_by_name(report, "bronze_unique_message_id")
    assert chk["status"] == "FAIL"
    assert chk["details"]["rows"] == 5
    assert chk["details"]["distinct_ids"] == 4


def test_detects_null_or_empty_identifiers(spark, tmp_path):
    """Empty/whitespace message_id in Bronze fails not-null and mandatory-fields checks."""
    cfg = get_storage_config(str(tmp_path))
    _build_valid_pipeline(spark, cfg)

    bad_id_df = spark.createDataFrame(
        [("   ", "sms_spam_collection", "+331", None, None, "Blank id", "ham", None, "2026-12-01T10:10:00Z")],
        schema=BRONZE_MESSAGE_JSON_SCHEMA,
    )
    upsert_records(bad_id_df, cfg.bronze_base_path, get_bronze_hudi_options(cfg), mode="append")

    report = validate_all_layers(spark, cfg, require_all_layers=True)
    assert report["status"] == "FAIL"
    assert _check_by_name(report, "bronze_message_id_not_null")["status"] == "FAIL"
    assert _check_by_name(report, "bronze_mandatory_fields_present")["status"] == "FAIL"


def test_detects_invalid_silver_values_and_inconsistencies(spark, tmp_path):
    """Invalid source/label/text and mismatched text_length/is_labeled in Silver are flagged as FAIL."""
    cfg = get_storage_config(str(tmp_path))
    _build_valid_pipeline(spark, cfg)

    now_ts = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)
    corrupted_silver = spark.createDataFrame(
        [
            (
                "bad-s1",
                "whatsapp",          # invalid source
                None,
                None,
                None,
                "   ",               # empty text after trim
                999,                 # wrong text_length
                "phishing",          # invalid label
                False,               # inconsistent with non-null label
                None,
                now_ts,
                date(2026, 12, 1),
                now_ts,
            )
        ],
        schema=SILVER_SCHEMA,
    )
    upsert_records(corrupted_silver, cfg.silver_base_path, get_silver_hudi_options(cfg), mode="append")

    report = validate_all_layers(spark, cfg, require_all_layers=True)
    assert report["status"] == "FAIL"
    assert _check_by_name(report, "silver_valid_sources")["status"] == "FAIL"
    assert _check_by_name(report, "silver_labels_valid_or_null")["status"] == "FAIL"
    assert _check_by_name(report, "silver_text_not_empty")["status"] == "FAIL"
    assert _check_by_name(report, "silver_text_length_consistent")["status"] == "FAIL"
    assert _check_by_name(report, "silver_is_labeled_consistent")["status"] == "FAIL"


def test_detects_incorrect_gold_aggregates(spark, tmp_path):
    """Tampered Gold message_count (with newer computed_at) fails gold_matches_silver_breakdown."""
    cfg = get_storage_config(str(tmp_path))
    _build_valid_pipeline(spark, cfg)

    future_ts = datetime.now(timezone.utc) + timedelta(minutes=5)
    tampered_gold = spark.createDataFrame(
        [
            (
                "2026-12-01|sms_spam_collection|spam",
                "2026-12-01",
                "sms_spam_collection",
                "spam",
                99,    # real count in Silver is 1
                100,
                8.0,
                1,
                0,
                1,
                future_ts,
            )
        ],
        schema=GOLD_SCHEMA,
    )
    upsert_records(tampered_gold, cfg.gold_base_path, get_gold_hudi_options(cfg), mode="append")

    report = validate_all_layers(spark, cfg, require_all_layers=True)
    assert report["status"] == "FAIL"
    chk = _check_by_name(report, "gold_matches_silver_breakdown")
    assert chk["status"] == "FAIL"
    assert len(chk["details"]["mismatched_buckets"]) == 1


def test_cli_nonzero_exit_code_and_isolation(tmp_path):
    """CLI exits with non-zero code on validation failure and operates purely inside tmp_path."""
    import subprocess

    cfg = get_storage_config(str(tmp_path))
    assert str(tmp_path) in cfg.bronze_base_path
    assert str(tmp_path) in cfg.silver_base_path
    assert str(tmp_path) in cfg.gold_base_path

    proc = subprocess.run(
        [sys.executable, "-m", "scripts.validate_storage", "--data-lake-root", str(tmp_path)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 1
    assert '"status": "FAIL"' in proc.stdout
