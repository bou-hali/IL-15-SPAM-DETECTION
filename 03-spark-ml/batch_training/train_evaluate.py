"""Train/Test split, evaluation metrics, model persistence, and batch training runner."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Tuple

from pyspark.ml import PipelineModel
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from batch_training.data_loader import filter_labeled_silver, read_silver_hudi
from batch_training.feature_pipeline import (
    ClassifierAlgorithm,
    SUPPORTED_ALGORITHMS,
    TokenizerType,
    VectorizerType,
    build_ml_pipeline,
    prepare_text_column,
)
from configs.ml_config import LABEL_TO_INDEX, MLConfig, get_ml_config
from configs.spark_config import create_spark_session


def deduplicate_by_text(
    df: DataFrame,
    text_col: str = "prepared_text",
    label_col: str = "label",
    drop_conflicting_labels: bool = True,
) -> Tuple[DataFrame, Dict[str, int]]:
    """Deduplicate labeled records on normalized text before Train/Test split to prevent data leakage.

    Strategy:
    - Detects normalized text groups having conflicting labels (>1 distinct label).
      When drop_conflicting_labels=True, those ambiguous groups are excluded completely.
    - Otherwise / for consistent groups, keeps one deterministic representative row per
      normalized text ordered by (ingestion_time DESC, message_id ASC).

    Known limits:
    - Exact normalized-text matching does not remove near-duplicates (e.g. differing URLs/numbers).
    - Deduplicating before splitting changes apparent class proportions if one class repeats more often.
    """
    if text_col not in df.columns:
        raise ValueError(f"Required text column '{text_col}' missing from DataFrame.")
    if label_col not in df.columns:
        raise ValueError(f"Required label column '{label_col}' missing from DataFrame.")

    rows_before = df.count()
    if rows_before == 0:
        return df, {
            "rows_before": 0,
            "rows_after": 0,
            "duplicates_removed": 0,
            "conflicting_text_groups": 0,
        }

    conflicting_texts_df = (
        df.groupBy(text_col)
        .agg(F.countDistinct(label_col).alias("_label_cnt"))
        .filter(F.col("_label_cnt") > 1)
        .select(text_col)
    )
    conflicting_groups = conflicting_texts_df.count()

    candidate_df = df
    if drop_conflicting_labels and conflicting_groups > 0:
        candidate_df = df.join(conflicting_texts_df, on=text_col, how="left_anti")

    order_cols = []
    if "ingestion_time" in candidate_df.columns:
        order_cols.append(F.col("ingestion_time").desc_nulls_last())
    if "message_id" in candidate_df.columns:
        order_cols.append(F.col("message_id").asc_nulls_last())
    if not order_cols:
        order_cols.append(F.col(label_col).asc_nulls_last())

    dedup_window = Window.partitionBy(text_col).orderBy(*order_cols)
    deduplicated_df = (
        candidate_df.withColumn("_dedup_rn", F.row_number().over(dedup_window))
        .filter(F.col("_dedup_rn") == 1)
        .drop("_dedup_rn")
    )

    rows_after = deduplicated_df.count()
    return deduplicated_df, {
        "rows_before": int(rows_before),
        "rows_after": int(rows_after),
        "duplicates_removed": int(rows_before - rows_after),
        "conflicting_text_groups": int(conflicting_groups),
    }


def validate_binary_classes(
    df: DataFrame,
    context: str = "dataset",
    label_col: str = "label_index",
) -> Dict[str, int]:
    """Ensure both 'ham' (0.0) and 'spam' (1.0) classes are present in df; raise ValueError otherwise."""
    if label_col not in df.columns:
        raise ValueError(f"Required label column '{label_col}' missing from {context}.")

    rows = (
        df.filter(F.col(label_col).isNotNull())
        .groupBy(F.col(label_col).cast("double").alias("_lbl"))
        .count()
        .collect()
    )
    counts_by_idx = {float(r["_lbl"]): int(r["count"]) for r in rows}
    ham_count = counts_by_idx.get(LABEL_TO_INDEX["ham"], 0)
    spam_count = counts_by_idx.get(LABEL_TO_INDEX["spam"], 0)

    missing = []
    if ham_count == 0:
        missing.append("ham")
    if spam_count == 0:
        missing.append("spam")

    if missing:
        raise ValueError(
            f"Missing required class(es) {missing} in {context} "
            f"(found ham={ham_count}, spam={spam_count}). Both 'spam' and 'ham' are mandatory."
        )

    return {"ham": ham_count, "spam": spam_count}


def split_train_test(
    df: DataFrame,
    train_ratio: float = 0.8,
    seed: int = 42,
    stratified: bool = True,
    label_col: str = "label_index",
    require_both_classes: bool = True,
) -> Tuple[DataFrame, DataFrame]:
    """Split a labeled DataFrame into (train_df, test_df), optionally stratified by label_index."""
    if not (0.0 < train_ratio < 1.0):
        raise ValueError(f"train_ratio must be strictly between 0 and 1, got {train_ratio}.")
    if label_col not in df.columns:
        raise ValueError(f"Required label column '{label_col}' missing from DataFrame.")
    if df.rdd.isEmpty():
        raise ValueError("Cannot split an empty DataFrame.")

    if require_both_classes:
        validate_binary_classes(df, context="input dataset before split", label_col=label_col)

    test_ratio = 1.0 - train_ratio
    if not stratified:
        train_df, test_df = df.randomSplit([train_ratio, test_ratio], seed=seed)
    else:
        ham_df = df.filter(F.col(label_col) == F.lit(LABEL_TO_INDEX["ham"]))
        spam_df = df.filter(F.col(label_col) == F.lit(LABEL_TO_INDEX["spam"]))

        ham_train, ham_test = ham_df.randomSplit([train_ratio, test_ratio], seed=seed)
        spam_train, spam_test = spam_df.randomSplit([train_ratio, test_ratio], seed=seed)

        train_df = ham_train.unionByName(spam_train)
        test_df = ham_test.unionByName(spam_test)

    if require_both_classes:
        validate_binary_classes(train_df, context="train split", label_col=label_col)
        validate_binary_classes(test_df, context="test split", label_col=label_col)

    return train_df, test_df


def compute_binary_metrics_from_counts(tp: int, fp: int, tn: int, fn: int) -> Dict[str, Any]:
    """Compute binary classification metrics and confusion matrix from TP/FP/TN/FN counts."""
    total = tp + fp + tn + fn
    accuracy = (tp + tn) / total if total > 0 else 0.0
    precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    f1_score = (2 * precision * recall) / (precision + recall) if (precision + recall) > 0 else 0.0
    specificity = tn / (tn + fp) if (tn + fp) > 0 else 0.0

    return {
        "total_samples": total,
        "accuracy": round(accuracy, 4),
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "f1_score": round(f1_score, 4),
        "specificity": round(specificity, 4),
        "confusion_matrix": {
            "tn": tn,
            "fp": fp,
            "fn": fn,
            "tp": tp,
        },
    }


def evaluate_predictions(
    predictions_df: DataFrame,
    label_col: str = "label_index",
    prediction_col: str = "prediction",
) -> Dict[str, Any]:
    """Evaluate Spark ML predictions (Accuracy, Precision, Recall, F1, Confusion Matrix, ROC-AUC)."""
    counts_rows = (
        predictions_df.select(
            F.col(label_col).cast("double").alias("lbl"),
            F.col(prediction_col).cast("double").alias("pred"),
        )
        .groupBy("lbl", "pred")
        .count()
        .collect()
    )

    counts: Dict[Tuple[float, float], int] = {
        (float(r["lbl"]), float(r["pred"])): int(r["count"])
        for r in counts_rows
        if r["lbl"] is not None and r["pred"] is not None
    }

    tn = counts.get((0.0, 0.0), 0)
    fp = counts.get((0.0, 1.0), 0)
    fn = counts.get((1.0, 0.0), 0)
    tp = counts.get((1.0, 1.0), 0)

    metrics = compute_binary_metrics_from_counts(tp=tp, fp=fp, tn=tn, fn=fn)

    # Spark MLlib MulticlassClassificationEvaluator cross-check (weighted metrics)
    if metrics["total_samples"] > 0:
        accuracy_eval = MulticlassClassificationEvaluator(
            labelCol=label_col, predictionCol=prediction_col, metricName="accuracy"
        )
        weighted_precision_eval = MulticlassClassificationEvaluator(
            labelCol=label_col, predictionCol=prediction_col, metricName="weightedPrecision"
        )
        weighted_recall_eval = MulticlassClassificationEvaluator(
            labelCol=label_col, predictionCol=prediction_col, metricName="weightedRecall"
        )
        weighted_f1_eval = MulticlassClassificationEvaluator(
            labelCol=label_col, predictionCol=prediction_col, metricName="f1"
        )

        metrics["spark_weighted"] = {
            "accuracy": round(float(accuracy_eval.evaluate(predictions_df)), 4),
            "weighted_precision": round(float(weighted_precision_eval.evaluate(predictions_df)), 4),
            "weighted_recall": round(float(weighted_recall_eval.evaluate(predictions_df)), 4),
            "weighted_f1": round(float(weighted_f1_eval.evaluate(predictions_df)), 4),
        }

        auc_col = (
            "probability"
            if "probability" in predictions_df.columns
            else ("rawPrediction" if "rawPrediction" in predictions_df.columns else None)
        )
        if auc_col is not None and (tp + fn) > 0 and (tn + fp) > 0:
            auc_eval = BinaryClassificationEvaluator(
                labelCol=label_col,
                rawPredictionCol=auc_col,
                metricName="areaUnderROC",
            )
            metrics["roc_auc"] = round(float(auc_eval.evaluate(predictions_df)), 4)
        else:
            metrics["roc_auc"] = None
    else:
        metrics["spark_weighted"] = None
        metrics["roc_auc"] = None

    return metrics


def save_model(
    model: PipelineModel,
    model_path: str,
    metrics: Dict[str, Any] | None = None,
    metrics_path: str | None = None,
) -> Dict[str, str]:
    """Persist a fitted Spark PipelineModel and optional JSON evaluation metrics."""
    target = Path(model_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    model.write().overwrite().save(str(target))

    result = {"model_path": str(target)}
    if metrics is not None and metrics_path:
        metrics_file = Path(metrics_path)
        metrics_file.parent.mkdir(parents=True, exist_ok=True)
        metrics_file.write_text(
            json.dumps(metrics, indent=2, ensure_ascii=False),
            encoding="utf-8",
        )
        result["metrics_path"] = str(metrics_file)

    return result


def load_model(model_path: str) -> PipelineModel:
    """Load a persisted Spark PipelineModel from disk."""
    target = Path(model_path)
    if not target.exists():
        raise FileNotFoundError(f"Spark ML PipelineModel not found at '{model_path}'.")
    return PipelineModel.load(str(target))


DEFAULT_ALGORITHMS: Tuple[ClassifierAlgorithm, ...] = ("naive_bayes", "logistic_regression")


def train_and_evaluate(
    spark: SparkSession,
    config: MLConfig,
    algorithms: Tuple[ClassifierAlgorithm, ...] = DEFAULT_ALGORITHMS,
    train_ratio: float = 0.8,
    seed: int = 42,
    include_subject: bool = True,
    deduplicate_text: bool = True,
    drop_conflicting_labels: bool = True,
    min_df: float = 2.0,
    tokenizer_type: TokenizerType = "regex",
    vectorizer_type: VectorizerType = "count_vectorizer",
    use_idf: bool = True,
    model_version: str = "v1",
    cv_folds: int = 0,
) -> Dict[str, Any]:
    """Load labeled Silver Hudi data, validate classes, split, train, evaluate, and save."""
    silver_df = read_silver_hudi(spark, config.silver_base_path)
    labeled_df = filter_labeled_silver(silver_df)
    prepared_df = prepare_text_column(labeled_df, include_subject=include_subject)
    prepared_df.cache()

    dedup_stats: Dict[str, int] | None = None
    split_source_df = prepared_df
    deduped_cached = False

    try:
        total_labeled = prepared_df.count()
        if total_labeled == 0:
            raise ValueError("No valid labeled ('spam'/'ham') records found in silver_messages.")

        if deduplicate_text:
            split_source_df, dedup_stats = deduplicate_by_text(
                prepared_df,
                text_col="prepared_text",
                label_col="label",
                drop_conflicting_labels=drop_conflicting_labels,
            )
            split_source_df.cache()
            deduped_cached = True
            if split_source_df.count() == 0:
                raise ValueError("No records left after text deduplication.")

        class_counts_before_split = validate_binary_classes(
            split_source_df,
            context="labeled silver dataset",
            label_col="label_index",
        )

        train_df, test_df = split_train_test(
            split_source_df,
            train_ratio=train_ratio,
            seed=seed,
            stratified=True,
            require_both_classes=True,
        )
        train_df.cache()
        test_df.cache()
        try:
            train_counts = validate_binary_classes(train_df, context="train split", label_col="label_index")
            test_counts = validate_binary_classes(test_df, context="test split", label_col="label_index")
            train_count = train_counts["ham"] + train_counts["spam"]
            test_count = test_counts["ham"] + test_counts["spam"]

            results: Dict[str, Dict[str, Any]] = {}
            best_algorithm: str | None = None
            best_model: PipelineModel | None = None
            best_score_tuple: Tuple[float, float, float] = (-1.0, -1.0, -1.0)

            for algo in algorithms:
                pipeline = build_ml_pipeline(
                    algorithm=algo,
                    include_subject=include_subject,
                    tokenizer_type=tokenizer_type,
                    vectorizer_type=vectorizer_type,
                    use_idf=use_idf,
                    min_df=min_df,
                )
                fitted_model = pipeline.fit(train_df)
                preds_df = fitted_model.transform(test_df)
                eval_metrics = evaluate_predictions(preds_df)

                if cv_folds and cv_folds >= 2:
                    cv_eval = MulticlassClassificationEvaluator(
                        labelCol="label_index",
                        predictionCol="prediction",
                        metricName="f1",
                    )
                    cv = CrossValidator(
                        estimator=pipeline,
                        estimatorParamMaps=ParamGridBuilder().build(),
                        evaluator=cv_eval,
                        numFolds=cv_folds,
                        seed=seed,
                    )
                    cv_model = cv.fit(train_df)
                    cv_scores = [float(m) for m in cv_model.avgMetrics]
                    # Compute per-fold variance if available via subModels/avgMetrics
                    eval_metrics["cv_folds"] = cv_folds
                    eval_metrics["cv_f1_mean"] = round(cv_scores[0], 4) if cv_scores else None

                results[algo] = eval_metrics

                if cv_folds and cv_folds >= 2 and eval_metrics.get("cv_f1_mean") is not None:
                    # Select best model strictly from training-set CV (never from held-out test_df)
                    score_tuple = (
                        float(eval_metrics["cv_f1_mean"]),
                        0.0,
                        0.0,
                    )
                else:
                    score_tuple = (
                        float(eval_metrics["f1_score"]),
                        float(eval_metrics.get("roc_auc") or 0.0),
                        float(eval_metrics["accuracy"]),
                    )
                if score_tuple > best_score_tuple:
                    best_score_tuple = score_tuple
                    best_algorithm = algo
                    best_model = fitted_model

            if best_model is None or best_algorithm is None:
                raise RuntimeError("No candidate model was trained.")

            report = {
                "trained_at": datetime.now(timezone.utc).isoformat(),
                "model_version": model_version,
                "silver_base_path": config.silver_base_path,
                "total_labeled_rows": total_labeled,
                "class_counts_before_split": class_counts_before_split,
                "deduplicate_text": deduplicate_text,
                "deduplication": dedup_stats,
                "train_rows": train_count,
                "train_class_counts": train_counts,
                "test_rows": test_count,
                "test_class_counts": test_counts,
                "best_algorithm": best_algorithm,
                "selection_criterion": "cv_f1_mean" if (cv_folds and cv_folds >= 2) else "test_f1_score",
                "models": results,
            }
            saved = save_model(
                model=best_model,
                model_path=config.model_path,
                metrics=report,
                metrics_path=config.metrics_path,
            )
            report["artifacts"] = saved
            return report
        finally:
            train_df.unpersist()
            test_df.unpersist()
    finally:
        if deduped_cached:
            split_source_df.unpersist()
        prepared_df.unpersist()


def main() -> None:
    parser = argparse.ArgumentParser(description="Train and evaluate Spark ML spam classifiers.")
    parser.add_argument("--data-lake-root", default=None, help="Override DATA_LAKE_ROOT path.")
    parser.add_argument("--train-ratio", type=float, default=0.8, help="Train split ratio.")
    parser.add_argument("--seed", type=int, default=42, help="Random seed.")
    parser.add_argument(
        "--no-deduplicate-text",
        action="store_true",
        help="Disable exact normalized-text deduplication before Train/Test split.",
    )
    parser.add_argument(
        "--algorithms",
        nargs="+",
        default=list(DEFAULT_ALGORITHMS),
        choices=list(SUPPORTED_ALGORITHMS),
        help="Algorithms to train and compare.",
    )
    parser.add_argument(
        "--cv-folds",
        type=int,
        default=0,
        help="Optional number of cross-validation folds on training split (e.g. 5).",
    )
    args = parser.parse_args()

    cfg = get_ml_config(args.data_lake_root)
    spark = create_spark_session("IL15-Train-Evaluate-ML", include_kafka=False)
    try:
        report = train_and_evaluate(
            spark=spark,
            config=cfg,
            algorithms=tuple(args.algorithms),
            train_ratio=args.train_ratio,
            seed=args.seed,
            deduplicate_text=not args.no_deduplicate_text,
            cv_folds=args.cv_folds,
        )
        print(json.dumps(report, indent=2, ensure_ascii=False))
    except (FileNotFoundError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
