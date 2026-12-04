"""Unit tests for Phase 2 split, evaluation metrics, save/load, and training guards."""

from __future__ import annotations

import json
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
)
from configs.ml_config import EXPECTED_SILVER_SCHEMA, get_ml_config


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


def test_split_train_test_validation_guards(spark):
    """Verify split_train_test validates ratios, required label column, and non-empty data."""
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
    # 2 TN, 1 FP, 1 FN, 2 TP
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
