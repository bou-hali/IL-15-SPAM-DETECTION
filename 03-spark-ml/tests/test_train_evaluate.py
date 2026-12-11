"""Unit and isolated end-to-end tests for Phase 2 split, validation, training, metrics, and save/load."""

from __future__ import annotations

import json
from dataclasses import replace
from unittest.mock import MagicMock

import pytest
from pyspark.ml.linalg import Vectors, VectorUDT
from pyspark.sql.types import DoubleType, StructField, StructType

from batch_training.feature_pipeline import prepare_text_column
from batch_training.train_evaluate import (
    compute_binary_metrics_from_counts,
    deduplicate_by_text,
    evaluate_predictions,
    load_model,
    save_model,
    split_train_test,
    train_and_evaluate,
    validate_binary_classes,
)
from configs.ml_config import EXPECTED_SILVER_SCHEMA, get_ml_config
from tests.conftest import d, ts, write_silver_hudi_table


def test_deduplicate_by_text_guards_and_empty_schema(spark):
    """Verify deduplicate_by_text validates required columns and handles 0-row DataFrames."""
    empty_silver = spark.createDataFrame([], schema=EXPECTED_SILVER_SCHEMA)

    with pytest.raises(ValueError, match="Required text column 'prepared_text' missing"):
        deduplicate_by_text(empty_silver)

    prepared_empty = prepare_text_column(empty_silver, include_subject=True)
    with pytest.raises(ValueError, match="Required label column 'missing_lbl' missing"):
        deduplicate_by_text(prepared_empty, label_col="missing_lbl")

    deduped, stats = deduplicate_by_text(prepared_empty)
    assert deduped.columns == prepared_empty.columns
    assert stats == {
        "rows_before": 0,
        "rows_after": 0,
        "duplicates_removed": 0,
        "conflicting_text_groups": 0,
    }


def test_deduplicate_by_text_removes_duplicates_and_conflicting_labels(spark):
    """Verify exact duplicate removal keeps latest ingestion_time and excludes conflicting labels."""
    rows = [
        ("m1", "same spam text", "spam", ts(2026, 12, 1, 9, 0)),
        ("m2", "same spam text", "spam", ts(2026, 12, 1, 10, 0)),
        ("m3", "conflict text", "spam", ts(2026, 12, 1, 9, 0)),
        ("m4", "conflict text", "ham", ts(2026, 12, 1, 10, 0)),
        ("m5", "unique ham text", "ham", ts(2026, 12, 1, 9, 0)),
    ]
    df = spark.createDataFrame(
        rows,
        schema=["message_id", "prepared_text", "label", "ingestion_time"],
    )

    deduped, stats = deduplicate_by_text(df, drop_conflicting_labels=True)
    kept_ids = {r["message_id"] for r in deduped.collect()}

    assert kept_ids == {"m2", "m5"}
    assert stats == {
        "rows_before": 5,
        "rows_after": 2,
        "duplicates_removed": 3,
        "conflicting_text_groups": 1,
    }


def test_validate_binary_classes_rejects_single_class_datasets(spark, tmp_path):
    """Verify explicit ValueError when either 'spam' or 'ham' is missing."""
    only_ham = spark.createDataFrame([(0.0,), (0.0,)], schema=["label_index"])
    with pytest.raises(ValueError, match="Missing required class\\(es\\) \\['spam'\\]"):
        validate_binary_classes(only_ham, context="unit-test")

    only_spam = spark.createDataFrame([(1.0,)], schema=["label_index"])
    with pytest.raises(ValueError, match="Missing required class\\(es\\) \\['ham'\\]"):
        validate_binary_classes(only_spam, context="unit-test")

    # End-to-end guard via train_and_evaluate on Hudi Silver table with only 'ham'
    cfg = get_ml_config(str(tmp_path))
    ham_only_silver = [
        (
            f"h-{i}",
            "sms_spam_collection",
            "Alice",
            None,
            None,
            f"Meeting at office number {i}",
            25,
            "ham",
            True,
            None,
            ts(2026, 12, 1, 10, i),
            d(2026, 12, 1),
            ts(2026, 12, 1, 10, 30),
        )
        for i in range(4)
    ]
    write_silver_hudi_table(spark, cfg.silver_base_path, ham_only_silver, mode="overwrite")

    with pytest.raises(ValueError, match="Missing required class\\(es\\) \\['spam'\\]"):
        train_and_evaluate(spark, cfg, min_df=1.0)


def test_split_train_test_validation_guards_and_stratification(spark):
    """Verify split_train_test validates guards and keeps both classes in train and test splits."""
    empty_silver = spark.createDataFrame([], schema=EXPECTED_SILVER_SCHEMA)

    with pytest.raises(ValueError, match="strictly between 0 and 1"):
        split_train_test(empty_silver, train_ratio=1.0)

    with pytest.raises(ValueError, match="strictly between 0 and 1"):
        split_train_test(empty_silver, train_ratio=0.0)

    with pytest.raises(ValueError, match="Required label column 'label_index' missing"):
        split_train_test(empty_silver, train_ratio=0.8)

    empty_with_label = spark.createDataFrame(
        [],
        schema=StructType([StructField("label_index", DoubleType(), nullable=False)]),
    )
    with pytest.raises(ValueError, match="Cannot split an empty DataFrame"):
        split_train_test(empty_with_label, train_ratio=0.8)

    balanced_rows = [(f"msg-{i}", 1.0 if i < 10 else 0.0) for i in range(20)]
    balanced_df = spark.createDataFrame(balanced_rows, schema=["message_id", "label_index"])
    train_df, test_df = split_train_test(balanced_df, train_ratio=0.7, seed=42, stratified=True)

    assert train_df.count() + test_df.count() == 20
    assert {r["label_index"] for r in train_df.select("label_index").distinct().collect()} == {0.0, 1.0}
    assert {r["label_index"] for r in test_df.select("label_index").distinct().collect()} == {0.0, 1.0}


def test_compute_binary_metrics_from_counts_exact_math():
    """Verify Accuracy, Precision, Recall, F1, Specificity, and Confusion Matrix math."""
    metrics = compute_binary_metrics_from_counts(tp=8, fp=2, tn=9, fn=1)

    assert metrics["total_samples"] == 20
    assert metrics["accuracy"] == 0.85
    assert metrics["precision"] == 0.8
    assert metrics["recall"] == 0.8889
    assert metrics["f1_score"] == 0.8421
    assert metrics["specificity"] == 0.8182
    assert metrics["confusion_matrix"] == {"tn": 9, "fp": 2, "fn": 1, "tp": 8}

    empty_metrics = compute_binary_metrics_from_counts(tp=0, fp=0, tn=0, fn=0)
    assert empty_metrics["total_samples"] == 0
    assert empty_metrics["f1_score"] == 0.0


def test_evaluate_predictions_on_numeric_label_prediction_pairs(spark):
    """Verify Spark evaluators and confusion matrix aggregation on pure numeric pairs."""
    schema = StructType(
        [
            StructField("label_index", DoubleType(), nullable=False),
            StructField("prediction", DoubleType(), nullable=False),
            StructField("rawPrediction", VectorUDT(), nullable=False),
        ]
    )
    numeric_pairs = [
        (0.0, 0.0, Vectors.dense([2.0, -2.0])),
        (0.0, 0.0, Vectors.dense([1.5, -1.5])),
        (0.0, 1.0, Vectors.dense([-0.5, 0.5])),
        (1.0, 0.0, Vectors.dense([0.3, -0.3])),
        (1.0, 1.0, Vectors.dense([-2.0, 2.0])),
        (1.0, 1.0, Vectors.dense([-1.8, 1.8])),
    ]
    df = spark.createDataFrame(numeric_pairs, schema=schema)
    result = evaluate_predictions(df)

    assert result["total_samples"] == 6
    assert result["confusion_matrix"] == {"tn": 2, "fp": 1, "fn": 1, "tp": 2}
    assert result["accuracy"] == round(4 / 6, 4)
    assert result["precision"] == round(2 / 3, 4)
    assert result["recall"] == round(2 / 3, 4)
    assert result["f1_score"] == round(2 / 3, 4)
    assert result["spark_weighted"] is not None
    assert result["roc_auc"] is not None


def test_save_and_load_model_contracts(tmp_path):
    """Verify save_model writer delegation, metrics JSON export, and load_model error guard."""
    missing_model = str(tmp_path / "models" / "nonexistent")
    with pytest.raises(FileNotFoundError, match="PipelineModel not found"):
        load_model(missing_model)

    mock_model = MagicMock()
    model_path = str(tmp_path / "models" / "spam_classifier_pipeline")
    metrics_path = str(tmp_path / "models" / "metrics.json")
    sample_metrics = {"best_algorithm": "logistic_regression", "f1_score": 0.95}

    saved = save_model(
        model=mock_model,
        model_path=model_path,
        metrics=sample_metrics,
        metrics_path=metrics_path,
    )

    mock_model.write.assert_called_once()
    mock_model.write.return_value.overwrite.assert_called_once()
    mock_model.write.return_value.overwrite.return_value.save.assert_called_once_with(model_path)

    assert saved["model_path"] == model_path
    assert saved["metrics_path"] == metrics_path
    assert json.loads((tmp_path / "models" / "metrics.json").read_text(encoding="utf-8")) == sample_metrics


def test_train_and_evaluate_refuses_without_silver_table(spark, tmp_path):
    """Verify training refuses to execute when silver_messages Hudi table does not exist."""
    cfg = get_ml_config(str(tmp_path))
    with pytest.raises(FileNotFoundError, match="Silver Hudi table not found"):
        train_and_evaluate(spark, cfg)


def test_train_and_evaluate_end_to_end_and_reload_consistency(spark, tmp_path):
    """Isolated synthetic Hudi test: fit, evaluate, save, reload, and verify identical predictions."""
    cfg = replace(
        get_ml_config(str(tmp_path)),
        model_path=str(tmp_path / "models" / "spam_classifier_pipeline"),
        metrics_path=str(tmp_path / "models" / "metrics.json"),
    )

    spam_texts = [
        "win free cash prize urgent call now",
        "free entry prize cash winner urgent",
        "urgent win free cash prize claim",
        "claim free prize cash win mobile",
        "win urgent free cash reward today",
        "free prize winner call urgent cash",
        "urgent free mobile cash prize win",
        "winner claim free cash prize now",
    ]
    ham_texts = [
        "meeting schedule review tomorrow office",
        "attached project report schedule review",
        "lunch meeting tomorrow afternoon team",
        "please review attached schedule update",
        "office meeting team report tomorrow",
        "project schedule attached review today",
        "team lunch meeting office schedule",
        "review report attached project update",
    ]

    rows = []
    for idx, text in enumerate(spam_texts):
        rows.append(
            (
                f"s-{idx}",
                "sms_spam_collection",
                "+447808722275",
                None,
                None,
                text,
                len(text),
                "spam",
                True,
                None,
                ts(2026, 12, 1, 10, idx),
                d(2026, 12, 1),
                ts(2026, 12, 1, 10, 30),
            )
        )
    for idx, text in enumerate(ham_texts):
        rows.append(
            (
                f"h-{idx}",
                "sms_spam_collection",
                "Alice",
                None,
                None,
                text,
                len(text),
                "ham",
                True,
                None,
                ts(2026, 12, 1, 11, idx),
                d(2026, 12, 1),
                ts(2026, 12, 1, 11, 30),
            )
        )
    # Include an unlabeled Enron row + a duplicate spam text to verify exclusion & deduplication
    rows.append(
        (
            "enron-unlabeled",
            "enron_email_dataset",
            "allen@enron.com",
            "rangel@enron.com",
            "Trading",
            "Schedule attached for gas desk",
            31,
            None,
            False,
            ts(2001, 10, 16, 14, 32),
            ts(2026, 12, 1, 12, 0),
            d(2026, 12, 1),
            ts(2026, 12, 1, 12, 5),
        )
    )
    rows.append(
        (
            "s-dup",
            "sms_spam_collection",
            "+447808722275",
            None,
            None,
            spam_texts[0],
            len(spam_texts[0]),
            "spam",
            True,
            None,
            ts(2026, 12, 1, 9, 0),
            d(2026, 12, 1),
            ts(2026, 12, 1, 10, 30),
        )
    )

    write_silver_hudi_table(spark, cfg.silver_base_path, rows, mode="overwrite")

    report = train_and_evaluate(
        spark,
        cfg,
        train_ratio=0.75,
        seed=42,
        min_df=1.0,
        model_version="test-v1",
    )

    assert report["total_labeled_rows"] == 17
    assert report["deduplication"]["duplicates_removed"] == 1
    assert report["model_version"] == "test-v1"
    assert set(report["models"].keys()) == {"naive_bayes", "logistic_regression"}
    assert report["best_algorithm"] in {"naive_bayes", "logistic_regression"}

    for algo_metrics in report["models"].values():
        for key in ("accuracy", "precision", "recall", "f1_score", "confusion_matrix"):
            assert key in algo_metrics

    saved_metrics = json.loads((tmp_path / "models" / "metrics.json").read_text(encoding="utf-8"))
    assert saved_metrics["best_algorithm"] == report["best_algorithm"]

    reloaded_model = load_model(cfg.model_path)
    check_df = spark.createDataFrame(
        [("win free cash prize urgent",), ("meeting schedule review office",)],
        schema=["prepared_text"],
    )
    preds_after_reload = reloaded_model.transform(check_df).select("prediction", "probability").collect()
    assert len(preds_after_reload) == 2
    assert preds_after_reload[0]["prediction"] == 1.0
    assert preds_after_reload[1]["prediction"] == 0.0
