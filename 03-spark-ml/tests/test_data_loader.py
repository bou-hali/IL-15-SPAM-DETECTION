"""Tests for Phase 1 Hudi Silver reader, schema verification, and strict label filtering."""

from __future__ import annotations

import pytest

from batch_training.data_loader import (
    filter_labeled_silver,
    hudi_table_exists,
    inspect_silver_schema,
    read_silver_hudi,
)
from configs.ml_config import EXPECTED_SILVER_SCHEMA
from tests.conftest import d, ts, write_silver_hudi_table


def test_missing_silver_hudi_table_raises_file_not_found(spark, tmp_path):
    """Reading an uninitialized Silver Hudi path must fail explicitly."""
    missing_path = str(tmp_path / "silver" / "messages")
    assert not hudi_table_exists(missing_path)
    with pytest.raises(FileNotFoundError, match="Silver Hudi table not found"):
        read_silver_hudi(spark, missing_path)


def test_inspect_silver_schema_and_filter_labeled_rows(spark, tmp_path):
    """Verify exact SILVER_SCHEMA inspection and strict filtering of labeled spam/ham rows."""
    silver_path = str(tmp_path / "silver" / "messages")
    rows = [
        # Valid SMS spam
        (
            "msg-1",
            "sms_spam_collection",
            "+447808722275",
            None,
            None,
            "URGENT! Win a free prize now!",
            30,
            "spam",
            True,
            None,
            ts(2026, 12, 1, 10, 0),
            d(2026, 12, 1),
            ts(2026, 12, 1, 10, 5),
        ),
        # Valid SMS ham (case/whitespace variation tested in filter)
        (
            "msg-2",
            "sms_spam_collection",
            "Alice",
            None,
            None,
            "See you at 4pm.",
            15,
            "ham",
            True,
            None,
            ts(2026, 12, 1, 10, 1),
            d(2026, 12, 1),
            ts(2026, 12, 1, 10, 5),
        ),
        # Valid Enron unlabeled (MUST be excluded)
        (
            "msg-3",
            "enron_email_dataset",
            "phillip.allen@enron.com",
            "ina.rangel@enron.com",
            "Schedule update",
            "Please review attached schedule.",
            32,
            None,
            False,
            ts(2001, 10, 16, 14, 32),
            ts(2026, 12, 1, 10, 2),
            d(2026, 12, 1),
            ts(2026, 12, 1, 10, 5),
        ),
        # Anomaly: is_labeled=True but label is NULL (MUST be excluded)
        (
            "msg-4",
            "sms_spam_collection",
            "Bob",
            None,
            None,
            "Inconsistent null label",
            23,
            None,
            True,
            None,
            ts(2026, 12, 1, 10, 3),
            d(2026, 12, 1),
            ts(2026, 12, 1, 10, 5),
        ),
        # Anomaly: is_labeled=True with unexpected label 'phishing' (MUST be excluded)
        (
            "msg-5",
            "enron_email_dataset",
            "bad@example.com",
            "user@enron.com",
            "Alert",
            "Unknown label category",
            22,
            "phishing",
            True,
            None,
            ts(2026, 12, 1, 10, 4),
            d(2026, 12, 1),
            ts(2026, 12, 1, 10, 5),
        ),
        # Anomaly: is_labeled=False even though label='spam' (MUST be excluded)
        (
            "msg-6",
            "sms_spam_collection",
            "Carol",
            None,
            None,
            "Flag mismatch",
            13,
            "spam",
            False,
            None,
            ts(2026, 12, 1, 10, 5),
            d(2026, 12, 1),
            ts(2026, 12, 1, 10, 5),
        ),
    ]

    write_silver_hudi_table(spark, silver_path, rows, mode="overwrite")
    assert hudi_table_exists(silver_path)

    df = read_silver_hudi(spark, silver_path)
    schema_info = inspect_silver_schema(df)

    assert schema_info["matches_expected_types"] is True
    # Note: Hudi places Hive partition column ('source') at the end when reading Parquet files
    assert set(schema_info["business_columns"]) == {f.name for f in EXPECTED_SILVER_SCHEMA.fields}
    assert any(c.startswith("_hoodie_") for c in schema_info["hudi_metadata_columns"])
    assert schema_info["missing_columns"] == []
    assert schema_info["extra_columns"] == []
    assert schema_info["type_mismatches"] == {}

    labeled_df = filter_labeled_silver(df)
    collected = {r["message_id"]: r for r in labeled_df.collect()}

    assert set(collected.keys()) == {"msg-1", "msg-2"}
    assert collected["msg-1"]["label"] == "spam"
    assert collected["msg-1"]["label_index"] == 1.0
    assert collected["msg-2"]["label"] == "ham"
    assert collected["msg-2"]["label_index"] == 0.0


def test_incremental_read_silver_hudi(spark, tmp_path):
    """Verify incremental Hudi reading returns only records committed after begin_instant."""
    silver_path = str(tmp_path / "silver" / "messages")
    batch1 = [
        (
            "inc-1",
            "sms_spam_collection",
            "Alice",
            None,
            None,
            "First batch ham message",
            23,
            "ham",
            True,
            None,
            ts(2026, 12, 1, 9, 0),
            d(2026, 12, 1),
            ts(2026, 12, 1, 9, 1),
        )
    ]
    write_silver_hudi_table(spark, silver_path, batch1, mode="overwrite")

    commits_after_1 = sorted(
        p.name.replace(".commit", "")
        for p in (tmp_path / "silver" / "messages" / ".hoodie").glob("*.commit")
        if not p.name.startswith(".")
    )
    assert len(commits_after_1) == 1
    first_instant = commits_after_1[0]

    batch2 = [
        (
            "inc-2",
            "sms_spam_collection",
            "+441234",
            None,
            None,
            "Second batch spam message",
            25,
            "spam",
            True,
            None,
            ts(2026, 12, 1, 10, 0),
            d(2026, 12, 1),
            ts(2026, 12, 1, 10, 1),
        )
    ]
    write_silver_hudi_table(spark, silver_path, batch2, mode="append")

    inc_df = read_silver_hudi(spark, silver_path, begin_instant=first_instant)
    inc_ids = [r["message_id"] for r in inc_df.collect()]
    assert inc_ids == ["inc-2"]
