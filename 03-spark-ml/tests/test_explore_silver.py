"""Tests for Phase 1 Silver exploration report (class distribution, missing values, anomalies)."""

from __future__ import annotations

from batch_training.explore_silver import explore_silver_data
from configs.ml_config import get_ml_config
from tests.conftest import d, ts, write_silver_hudi_table


def test_explore_silver_data_computes_distributions_missing_and_anomalies(spark, tmp_path):
    """Run full Phase 1 exploration on a Hudi silver_messages table and validate all metrics."""
    cfg = get_ml_config(str(tmp_path))

    rows = [
        # 2 SMS spam
        (
            "e-1",
            "sms_spam_collection",
            "+447808722275",
            None,
            None,
            "FREE entry! Win 1000 cash now",
            29,
            "spam",
            True,
            None,
            ts(2026, 12, 1, 10, 0),
            d(2026, 12, 1),
            ts(2026, 12, 1, 10, 5),
        ),
        (
            "e-2",
            "sms_spam_collection",
            "+447808722276",
            None,
            None,
            "URGENT call 09061743811",
            23,
            "spam",
            True,
            None,
            ts(2026, 12, 1, 10, 1),
            d(2026, 12, 1),
            ts(2026, 12, 1, 10, 5),
        ),
        # 1 SMS ham
        (
            "e-3",
            "sms_spam_collection",
            "John",
            None,
            None,
            "Meeting at 4pm",
            14,
            "ham",
            True,
            None,
            ts(2026, 12, 1, 10, 2),
            d(2026, 12, 1),
            ts(2026, 12, 1, 10, 5),
        ),
        # 1 Enron labeled ham
        (
            "e-4",
            "enron_email_dataset",
            "phillip.allen@enron.com",
            "ina.rangel@enron.com",
            "Power Schedule",
            "Attached schedule",
            17,
            "ham",
            True,
            ts(2001, 10, 16, 14, 32),
            ts(2026, 12, 1, 10, 3),
            d(2026, 12, 1),
            ts(2026, 12, 1, 10, 5),
        ),
        # 1 Enron unlabeled (NULL label)
        (
            "e-5",
            "enron_email_dataset",
            "jeff.skilling@enron.com",
            "ken.lay@enron.com",
            "Q4 Review",
            "Let us review Q4 numbers.",
            25,
            None,
            False,
            ts(2001, 10, 17, 9, 0),
            ts(2026, 12, 1, 10, 4),
            d(2026, 12, 1),
            ts(2026, 12, 1, 10, 5),
        ),
        # 1 anomaly: wrong text_length (999 instead of 12) + unknown label 'suspicious' + is_labeled=True
        (
            "e-6",
            "sms_spam_collection",
            None,
            None,
            None,
            "Anomaly text",
            999,
            "suspicious",
            True,
            None,
            ts(2026, 12, 1, 10, 5),
            d(2026, 12, 1),
            ts(2026, 12, 1, 10, 5),
        ),
    ]

    write_silver_hudi_table(spark, cfg.silver_base_path, rows, mode="overwrite")
    report = explore_silver_data(spark, cfg)

    assert report["total_rows"] == 6
    assert report["excluded_rows"] == 2  # e-5 (NULL) + e-6 ('suspicious')
    assert report["schema"]["matches_expected_types"] is True
    assert report["source_breakdown"] == {"sms_spam_collection": 4, "enron_email_dataset": 2}
    assert report["is_labeled_breakdown"] == {"True": 5, "False": 1}
    assert report["raw_label_breakdown"] == {"spam": 2, "ham": 2, "NULL": 1, "suspicious": 1}

    # Missing values check
    assert report["missing_values"]["sender"]["null_count"] == 1
    assert report["missing_values"]["recipient"]["null_count"] == 4
    assert report["missing_values"]["subject"]["null_count"] == 4
    assert report["missing_values"]["event_time"]["null_count"] == 4
    assert report["missing_values"]["label"]["null_count"] == 1

    # Anomalies check
    assert report["anomalies"]["duplicate_message_ids"] == 0
    assert report["anomalies"]["text_length_mismatch"] == 1
    assert report["anomalies"]["unexpected_non_null_labels"] == {"suspicious": 1}
    assert report["anomalies"]["is_labeled_inconsistency"] == 0

    # Filtered class distribution
    dist = report["labeled_distribution"]
    assert dist["total_labeled_valid"] == 4
    assert dist["classes"] == {
        "spam": {"count": 2, "pct": 50.0},
        "ham": {"count": 2, "pct": 50.0},
    }
    assert dist["spam_ham_ratio"] == 1.0
    assert dist["by_source"] == {
        "sms_spam_collection": {"spam": 2, "ham": 1},
        "enron_email_dataset": {"ham": 1},
    }
