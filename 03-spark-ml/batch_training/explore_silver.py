"""Phase 1 exploration script for Apache Hudi silver_messages (no model training)."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any, Dict, List

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from batch_training.data_loader import (
    filter_labeled_silver,
    inspect_silver_schema,
    read_silver_hudi,
)
from configs.ml_config import MLConfig, VALID_LABELS, VALID_SOURCES, get_ml_config
from configs.spark_config import create_spark_session


def _compute_missing_values(df: DataFrame, total_rows: int, business_columns: List[str]) -> Dict[str, Any]:
    """Count NULL and blank string values for every business column in a single Spark pass."""
    if total_rows == 0:
        return {col: {"null_count": 0, "null_pct": 0.0, "blank_count": 0} for col in business_columns}

    string_cols = {
        f.name for f in df.schema.fields if isinstance(f.dataType, StringType) and f.name in business_columns
    }
    agg_exprs = []
    for col in business_columns:
        agg_exprs.append(F.sum(F.when(F.col(col).isNull(), 1).otherwise(0)).cast("long").alias(f"{col}__null"))
        if col in string_cols:
            agg_exprs.append(
                F.sum(F.when(F.col(col).isNotNull() & (F.trim(F.col(col)) == ""), 1).otherwise(0))
                .cast("long")
                .alias(f"{col}__blank")
            )

    row = df.agg(*agg_exprs).collect()[0].asDict()
    summary: Dict[str, Any] = {}
    for col in business_columns:
        null_count = int(row[f"{col}__null"] or 0)
        blank_count = int(row.get(f"{col}__blank") or 0)
        summary[col] = {
            "null_count": null_count,
            "null_pct": round((null_count / total_rows) * 100.0, 2),
            "blank_count": blank_count,
        }
    return summary


def _detect_anomalies(df: DataFrame, total_rows: int) -> Dict[str, Any]:
    """Detect schema, integrity, label, and text anomalies across Silver rows."""
    if total_rows == 0:
        return {
            "duplicate_message_ids": 0,
            "null_or_empty_message_id": 0,
            "invalid_source_count": 0,
            "empty_or_null_text": 0,
            "text_length_mismatch": 0,
            "is_labeled_inconsistency": 0,
            "unexpected_non_null_labels": {},
            "null_ingestion_time": 0,
            "null_ingestion_date": 0,
        }

    normalized_label = F.lower(F.trim(F.col("label")))

    counts = df.agg(
        F.sum(F.when(F.col("message_id").isNull() | (F.trim(F.col("message_id")) == ""), 1).otherwise(0))
        .cast("long")
        .alias("null_or_empty_message_id"),
        F.sum(F.when(F.col("source").isNull() | (~F.col("source").isin(list(VALID_SOURCES))), 1).otherwise(0))
        .cast("long")
        .alias("invalid_source_count"),
        F.sum(F.when(F.col("text").isNull() | (F.trim(F.col("text")) == ""), 1).otherwise(0))
        .cast("long")
        .alias("empty_or_null_text"),
        F.sum(
            F.when(
                F.col("text").isNull() | F.col("text_length").isNull() | (F.length(F.col("text")) != F.col("text_length")),
                1,
            ).otherwise(0)
        )
        .cast("long")
        .alias("text_length_mismatch"),
        F.sum(
            F.when(
                ((F.col("is_labeled") == F.lit(True)) & F.col("label").isNull())
                | ((F.col("is_labeled") == F.lit(False)) & F.col("label").isNotNull())
                | F.col("is_labeled").isNull(),
                1,
            ).otherwise(0)
        )
        .cast("long")
        .alias("is_labeled_inconsistency"),
        F.sum(F.when(F.col("ingestion_time").isNull(), 1).otherwise(0))
        .cast("long")
        .alias("null_ingestion_time"),
        F.sum(F.when(F.col("ingestion_date").isNull(), 1).otherwise(0))
        .cast("long")
        .alias("null_ingestion_date"),
    ).collect()[0].asDict()

    distinct_ids = df.filter(F.col("message_id").isNotNull()).select("message_id").distinct().count()
    non_null_ids = df.filter(F.col("message_id").isNotNull()).count()

    unexpected_labels_rows = (
        df.filter(F.col("label").isNotNull() & (~normalized_label.isin(list(VALID_LABELS))))
        .groupBy(F.col("label"))
        .count()
        .collect()
    )

    return {
        "duplicate_message_ids": int(non_null_ids - distinct_ids),
        "null_or_empty_message_id": int(counts["null_or_empty_message_id"] or 0),
        "invalid_source_count": int(counts["invalid_source_count"] or 0),
        "empty_or_null_text": int(counts["empty_or_null_text"] or 0),
        "text_length_mismatch": int(counts["text_length_mismatch"] or 0),
        "is_labeled_inconsistency": int(counts["is_labeled_inconsistency"] or 0),
        "unexpected_non_null_labels": {str(r["label"]): int(r["count"]) for r in unexpected_labels_rows},
        "null_ingestion_time": int(counts["null_ingestion_time"] or 0),
        "null_ingestion_date": int(counts["null_ingestion_date"] or 0),
    }


def _compute_class_distribution(labeled_df: DataFrame, labeled_count: int) -> Dict[str, Any]:
    """Compute class counts, ratios, per-source breakdown, and text length stats on labeled rows."""
    if labeled_count == 0:
        return {
            "total_labeled_valid": 0,
            "classes": {},
            "spam_ham_ratio": None,
            "by_source": {},
            "text_length_by_class": {},
        }

    class_rows = labeled_df.groupBy("label").count().collect()
    classes: Dict[str, Dict[str, Any]] = {}
    for r in class_rows:
        cnt = int(r["count"])
        classes[str(r["label"])] = {
            "count": cnt,
            "pct": round((cnt / labeled_count) * 100.0, 2),
        }

    spam_count = classes.get("spam", {}).get("count", 0)
    ham_count = classes.get("ham", {}).get("count", 0)
    spam_ham_ratio = round(spam_count / ham_count, 4) if ham_count > 0 else None

    source_rows = labeled_df.groupBy("source", "label").count().collect()
    by_source: Dict[str, Dict[str, int]] = {}
    for r in source_rows:
        src = str(r["source"])
        lbl = str(r["label"])
        by_source.setdefault(src, {})[lbl] = int(r["count"])

    length_rows = (
        labeled_df.groupBy("label")
        .agg(
            F.min("text_length").alias("min_length"),
            F.max("text_length").alias("max_length"),
            F.round(F.avg("text_length"), 2).alias("avg_length"),
        )
        .collect()
    )
    text_length_by_class = {
        str(r["label"]): {
            "min": int(r["min_length"]),
            "max": int(r["max_length"]),
            "avg": float(r["avg_length"]),
        }
        for r in length_rows
    }

    distinct_norm_texts = (
        labeled_df.select(
            F.lower(F.trim(F.regexp_replace(F.col("text"), r"\s+", " "))).alias("_norm_text")
        )
        .distinct()
        .count()
    )

    return {
        "total_labeled_valid": labeled_count,
        "unique_normalized_texts": distinct_norm_texts,
        "duplicate_normalized_texts": int(labeled_count - distinct_norm_texts),
        "classes": classes,
        "spam_ham_ratio": spam_ham_ratio,
        "by_source": by_source,
        "text_length_by_class": text_length_by_class,
    }


def explore_silver_data(spark: SparkSession, config: MLConfig) -> Dict[str, Any]:
    """Read Hudi silver_messages, inspect schema/anomalies, filter labeled rows, and summarize distributions."""
    silver_df = read_silver_hudi(spark, config.silver_base_path)
    silver_df.cache()
    try:
        schema_report = inspect_silver_schema(silver_df)
        total_rows = silver_df.count()

        source_rows = silver_df.groupBy("source").count().collect()
        source_breakdown = {str(r["source"]): int(r["count"]) for r in source_rows}

        is_labeled_rows = silver_df.groupBy("is_labeled").count().collect()
        is_labeled_breakdown = {str(r["is_labeled"]): int(r["count"]) for r in is_labeled_rows}

        raw_label_rows = silver_df.groupBy("label").count().collect()
        raw_label_breakdown = {
            ("NULL" if r["label"] is None else str(r["label"])): int(r["count"])
            for r in raw_label_rows
        }

        missing_values = _compute_missing_values(
            silver_df, total_rows, schema_report["business_columns"]
        )
        anomalies = _detect_anomalies(silver_df, total_rows)

        labeled_df = filter_labeled_silver(silver_df)
        labeled_df.cache()
        try:
            labeled_count = labeled_df.count()
            class_distribution = _compute_class_distribution(labeled_df, labeled_count)
        finally:
            labeled_df.unpersist()

        return {
            "silver_base_path": config.silver_base_path,
            "silver_table_name": config.silver_table_name,
            "total_rows": total_rows,
            "excluded_rows": total_rows - labeled_count,
            "schema": schema_report,
            "source_breakdown": source_breakdown,
            "is_labeled_breakdown": is_labeled_breakdown,
            "raw_label_breakdown": raw_label_breakdown,
            "missing_values": missing_values,
            "anomalies": anomalies,
            "labeled_distribution": class_distribution,
        }
    finally:
        silver_df.unpersist()


def main() -> None:
    parser = argparse.ArgumentParser(description="Explore Apache Hudi silver_messages table (Phase 1).")
    parser.add_argument("--data-lake-root", default=None, help="Override DATA_LAKE_ROOT path.")
    parser.add_argument("--silver-path", default=None, help="Override HUDI_SILVER_BASE_PATH directly.")
    args = parser.parse_args()

    cfg = get_ml_config(args.data_lake_root)
    if args.silver_path:
        from dataclasses import replace

        cfg = replace(cfg, silver_base_path=args.silver_path)

    spark = create_spark_session("IL15-Explore-Silver", include_kafka=False)
    try:
        report = explore_silver_data(spark, cfg)
        print(json.dumps(report, indent=2, ensure_ascii=False))
    except FileNotFoundError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
