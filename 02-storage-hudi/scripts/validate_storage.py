"""End-to-end validation of Bronze, Silver, Gold Hudi tables, DLQ, and checkpoints."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, List

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from configs.spark_config import create_spark_session
from configs.storage_config import (
    BRONZE_MESSAGE_JSON_SCHEMA,
    GOLD_SCHEMA,
    SILVER_SCHEMA,
    StorageConfig,
    VALID_LABELS,
    VALID_SOURCES,
    get_storage_config,
)
from scripts.hudi_operations import get_table_metadata, read_hudi_table, table_exists


def _count_dlq_records(spark: SparkSession, dlq_dir: str) -> int:
    """Count total JSONL records stored across DLQ subdirectories."""
    root = Path(dlq_dir)
    if not root.is_dir():
        return 0
    json_dirs = [str(p) for p in root.iterdir() if p.is_dir()]
    if not json_dirs:
        return 0
    return sum(spark.read.json(d).count() for d in json_dirs)


def _inspect_checkpoint(checkpoint_dir: str) -> Dict[str, Any]:
    """Inspect Spark Structured Streaming checkpoint directories."""
    root = Path(checkpoint_dir)
    offsets_dir = root / "offsets"
    commits_dir = root / "commits"
    offsets = sorted(p.name for p in offsets_dir.iterdir() if not p.name.startswith(".")) if offsets_dir.is_dir() else []
    commits = sorted(p.name for p in commits_dir.iterdir() if not p.name.startswith(".")) if commits_dir.is_dir() else []
    return {
        "exists": root.is_dir(),
        "path": checkpoint_dir,
        "offset_batches": offsets,
        "commit_batches": commits,
        "in_sync": offsets == commits,
    }


def _check_schema(
    df: DataFrame,
    expected_schema: StructType,
    allow_extra_columns: bool = False,
) -> Dict[str, Any]:
    """Compare DataFrame columns and Spark types (ignoring Hudi _hoodie_* metadata) against expected_schema."""
    actual = {
        f.name: f.dataType.simpleString()
        for f in df.schema.fields
        if not f.name.startswith("_hoodie_")
    }
    expected = {f.name: f.dataType.simpleString() for f in expected_schema.fields}

    missing = sorted(name for name in expected if name not in actual)
    extra = [] if allow_extra_columns else sorted(name for name in actual if name not in expected)
    type_mismatches = {
        name: {"expected": expected[name], "actual": actual[name]}
        for name in expected
        if name in actual and actual[name] != expected[name]
    }
    passed = not missing and not extra and not type_mismatches
    return {
        "passed": passed,
        "missing_columns": missing,
        "extra_columns": extra,
        "type_mismatches": type_mismatches,
    }


def validate_all_layers(
    spark: SparkSession,
    config: StorageConfig,
    require_all_layers: bool = True,
) -> Dict[str, Any]:
    """Run integrity, uniqueness, schema, and cross-layer checks across the Lakehouse."""
    checks: List[Dict[str, Any]] = []
    anomalies: List[Dict[str, Any]] = []
    layers: Dict[str, Any] = {}

    def _record_check(table: str, name: str, passed: bool, details: Any = None) -> None:
        status = "PASS" if passed else "FAIL"
        entry = {"table": table, "name": name, "status": status, "passed": bool(passed), "details": details}
        checks.append(entry)
        if not passed:
            anomalies.append({"table": table, "check": name, "details": details})

    # --- 1. BRONZE (bronze_messages) ---
    bronze_present = table_exists(config.bronze_base_path)
    _record_check(
        config.bronze_table_name,
        "bronze_table_exists",
        bronze_present or not require_all_layers,
        config.bronze_base_path,
    )
    bronze_count = 0
    if bronze_present:
        bronze_df = read_hudi_table(spark, config.bronze_base_path)
        bronze_count = bronze_df.count()

        schema_res = _check_schema(bronze_df, BRONZE_MESSAGE_JSON_SCHEMA, allow_extra_columns=True)
        _record_check(config.bronze_table_name, "bronze_schema_valid", schema_res["passed"], schema_res)

        null_id_count = bronze_df.filter(
            F.col("message_id").isNull() | (F.trim(F.col("message_id")) == "")
        ).count()
        _record_check(
            config.bronze_table_name,
            "bronze_message_id_not_null",
            null_id_count == 0,
            {"null_or_empty_ids": null_id_count},
        )

        non_null_ids = bronze_df.filter(F.col("message_id").isNotNull() & (F.trim(F.col("message_id")) != ""))
        non_null_count = non_null_ids.count()
        distinct_id_count = non_null_ids.select("message_id").distinct().count()
        _record_check(
            config.bronze_table_name,
            "bronze_unique_message_id",
            non_null_count == distinct_id_count,
            {"rows": non_null_count, "distinct_ids": distinct_id_count},
        )

        missing_mandatory = bronze_df.filter(
            F.col("message_id").isNull()
            | (F.trim(F.col("message_id")) == "")
            | F.col("source").isNull()
            | (F.trim(F.col("source")) == "")
            | F.col("text").isNull()
            | (F.trim(F.col("text")) == "")
            | F.col("ingestion_time").isNull()
            | (F.trim(F.col("ingestion_time")) == "")
        ).count()
        _record_check(
            config.bronze_table_name,
            "bronze_mandatory_fields_present",
            missing_mandatory == 0,
            {"invalid_rows": missing_mandatory},
        )

        bronze_meta = get_table_metadata(config.bronze_base_path)
        layers["bronze"] = {
            "table_name": config.bronze_table_name,
            "row_count": bronze_count,
            "partitions": bronze_meta["partitions"],
            "commit_count": bronze_meta["commit_count"],
            "parquet_file_count": bronze_meta["parquet_file_count"],
        }

    # --- 2. SILVER (silver_messages) ---
    silver_present = table_exists(config.silver_base_path)
    _record_check(
        config.silver_table_name,
        "silver_table_exists",
        silver_present or not require_all_layers,
        config.silver_base_path,
    )
    silver_df = None
    silver_count = 0
    if silver_present:
        silver_df = read_hudi_table(spark, config.silver_base_path)
        silver_count = silver_df.count()

        schema_res = _check_schema(silver_df, SILVER_SCHEMA, allow_extra_columns=False)
        _record_check(config.silver_table_name, "silver_schema_valid", schema_res["passed"], schema_res)

        silver_null_ids = silver_df.filter(
            F.col("message_id").isNull() | (F.trim(F.col("message_id")) == "")
        ).count()
        _record_check(
            config.silver_table_name,
            "silver_message_id_not_null",
            silver_null_ids == 0,
            {"null_or_empty_ids": silver_null_ids},
        )

        non_null_silver = silver_df.filter(F.col("message_id").isNotNull() & (F.trim(F.col("message_id")) != ""))
        non_null_silver_count = non_null_silver.count()
        silver_distinct = non_null_silver.select("message_id").distinct().count()
        _record_check(
            config.silver_table_name,
            "silver_unique_message_id",
            non_null_silver_count == silver_distinct,
            {"rows": non_null_silver_count, "distinct_ids": silver_distinct},
        )

        empty_text_count = silver_df.filter(
            F.col("text").isNull() | (F.trim(F.col("text")) == "")
        ).count()
        _record_check(
            config.silver_table_name,
            "silver_text_not_empty",
            empty_text_count == 0,
            {"empty_text_rows": empty_text_count},
        )

        invalid_sources = silver_df.filter(
            F.col("source").isNull() | (~F.col("source").isin(list(VALID_SOURCES)))
        ).count()
        _record_check(
            config.silver_table_name,
            "silver_valid_sources",
            invalid_sources == 0,
            {"invalid_source_rows": invalid_sources},
        )

        invalid_labels = silver_df.filter(
            F.col("label").isNotNull() & (~F.col("label").isin(list(VALID_LABELS)))
        ).count()
        _record_check(
            config.silver_table_name,
            "silver_labels_valid_or_null",
            invalid_labels == 0,
            {"invalid_labels": invalid_labels},
        )

        text_length_mismatch = silver_df.filter(
            F.col("text_length").isNull() | (F.col("text_length") != F.length(F.col("text")))
        ).count()
        _record_check(
            config.silver_table_name,
            "silver_text_length_consistent",
            text_length_mismatch == 0,
            {"mismatch_rows": text_length_mismatch},
        )

        label_mismatch = silver_df.filter(
            F.col("is_labeled").isNull() | (F.col("is_labeled") != F.col("label").isNotNull())
        ).count()
        _record_check(
            config.silver_table_name,
            "silver_is_labeled_consistent",
            label_mismatch == 0,
            {"mismatch_rows": label_mismatch},
        )

        missing_ingestion = silver_df.filter(
            F.col("ingestion_time").isNull() | F.col("ingestion_date").isNull()
        ).count()
        _record_check(
            config.silver_table_name,
            "silver_ingestion_timestamps_present",
            missing_ingestion == 0,
            {"missing_rows": missing_ingestion},
        )

        label_dist = {
            (r["label"] if r["label"] is not None else "unlabeled"): r["count"]
            for r in silver_df.groupBy("label").count().collect()
        }
        silver_meta = get_table_metadata(config.silver_base_path)
        layers["silver"] = {
            "table_name": config.silver_table_name,
            "row_count": silver_count,
            "partitions": silver_meta["partitions"],
            "commit_count": silver_meta["commit_count"],
            "parquet_file_count": silver_meta["parquet_file_count"],
            "label_distribution": label_dist,
        }

    # --- 3. GOLD (gold_message_statistics) ---
    gold_present = table_exists(config.gold_base_path)
    _record_check(
        config.gold_table_name,
        "gold_table_exists",
        gold_present or not require_all_layers,
        config.gold_base_path,
    )
    if gold_present:
        gold_df = read_hudi_table(spark, config.gold_base_path)
        gold_count = gold_df.count()

        schema_res = _check_schema(gold_df, GOLD_SCHEMA, allow_extra_columns=False)
        _record_check(config.gold_table_name, "gold_schema_valid", schema_res["passed"], schema_res)

        gold_null_ids = gold_df.filter(
            F.col("stat_id").isNull() | (F.trim(F.col("stat_id")) == "")
        ).count()
        _record_check(
            config.gold_table_name,
            "gold_stat_id_not_null",
            gold_null_ids == 0,
            {"null_or_empty_stat_ids": gold_null_ids},
        )

        non_null_gold = gold_df.filter(F.col("stat_id").isNotNull() & (F.trim(F.col("stat_id")) != ""))
        non_null_gold_count = non_null_gold.count()
        gold_distinct = non_null_gold.select("stat_id").distinct().count()
        _record_check(
            config.gold_table_name,
            "gold_unique_stat_id",
            non_null_gold_count == gold_distinct,
            {"rows": non_null_gold_count, "distinct_ids": gold_distinct},
        )

        invalid_categories = gold_df.filter(
            F.col("label_category").isNull()
            | (~F.col("label_category").isin(["spam", "ham", "unlabeled"]))
        ).count()
        _record_check(
            config.gold_table_name,
            "gold_valid_label_categories",
            invalid_categories == 0,
            {"invalid": invalid_categories},
        )

        non_positive_counts = gold_df.filter(
            F.col("message_count").isNull() | (F.col("message_count") <= 0)
        ).count()
        _record_check(
            config.gold_table_name,
            "gold_positive_message_count",
            non_positive_counts == 0,
            {"non_positive_rows": non_positive_counts},
        )

        inconsistent_aggs = gold_df.filter(
            (F.col("total_messages_for_source_date") < F.col("message_count"))
            | (F.col("avg_text_length") < 0)
            | (F.col("missing_event_time_count") < 0)
            | (F.col("missing_event_time_count") > F.col("message_count"))
            | (F.col("missing_sender_count") < 0)
            | (F.col("missing_sender_count") > F.col("message_count"))
            | (F.col("missing_subject_count") < 0)
            | (F.col("missing_subject_count") > F.col("message_count"))
        ).count()
        _record_check(
            config.gold_table_name,
            "gold_aggregates_consistent",
            inconsistent_aggs == 0,
            {"inconsistent_rows": inconsistent_aggs},
        )

        gold_total_row = gold_df.agg(F.coalesce(F.sum("message_count"), F.lit(0)).alias("total")).collect()[0]
        gold_total_messages = int(gold_total_row["total"])

        # Cross-layer check: compare Gold (stat_date, source, label_category, message_count) against Silver
        if silver_df is not None:
            expected_breakdown = (
                silver_df.withColumn("stat_date", F.date_format(F.col("ingestion_date"), "yyyy-MM-dd"))
                .withColumn("label_category", F.coalesce(F.col("label"), F.lit("unlabeled")))
                .groupBy("stat_date", "source", "label_category")
                .agg(F.count("*").cast("long").alias("expected_count"))
            )
            actual_breakdown = gold_df.select(
                "stat_date",
                "source",
                "label_category",
                F.col("message_count").alias("actual_count"),
            )
            mismatches = (
                expected_breakdown.join(
                    actual_breakdown,
                    on=["stat_date", "source", "label_category"],
                    how="full_outer",
                )
                .filter(
                    F.col("expected_count").isNull()
                    | F.col("actual_count").isNull()
                    | (F.col("expected_count") != F.col("actual_count"))
                )
                .collect()
            )
            _record_check(
                config.gold_table_name,
                "gold_matches_silver_breakdown",
                len(mismatches) == 0,
                {
                    "gold_sum": gold_total_messages,
                    "silver_count": silver_count,
                    "mismatched_buckets": [r.asDict() for r in mismatches],
                },
            )

        gold_meta = get_table_metadata(config.gold_base_path)
        layers["gold"] = {
            "table_name": config.gold_table_name,
            "row_count": gold_count,
            "total_messages_aggregated": gold_total_messages,
            "partitions": gold_meta["partitions"],
            "commit_count": gold_meta["commit_count"],
            "parquet_file_count": gold_meta["parquet_file_count"],
        }

    # --- 4. DLQ & CHECKPOINTS ---
    dlq_bronze = _count_dlq_records(spark, config.dlq_bronze_path)
    dlq_silver = _count_dlq_records(spark, config.dlq_silver_path)
    checkpoint_info = _inspect_checkpoint(config.checkpoint_bronze_path)
    if checkpoint_info["exists"]:
        _record_check("checkpoint", "bronze_checkpoint_in_sync", checkpoint_info["in_sync"], checkpoint_info)

    passed_count = sum(1 for c in checks if c["passed"])
    failed_count = len(checks) - passed_count
    overall_status = "PASS" if failed_count == 0 else "FAIL"

    return {
        "status": overall_status,
        "summary": {
            "status": overall_status,
            "total_checks": len(checks),
            "passed_checks": passed_count,
            "failed_checks": failed_count,
            "row_counts": {
                "bronze": layers.get("bronze", {}).get("row_count"),
                "silver": layers.get("silver", {}).get("row_count"),
                "gold": layers.get("gold", {}).get("row_count"),
            },
        },
        "checks": checks,
        "anomalies": anomalies,
        "layers": layers,
        "dlq": {"bronze_rejected": dlq_bronze, "silver_rejected": dlq_silver},
        "checkpoint": checkpoint_info,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Validate Bronze, Silver, and Gold Hudi Lakehouse.")
    parser.add_argument("--data-lake-root", default=None, help="Override data-lake root directory.")
    parser.add_argument(
        "--allow-partial",
        action="store_true",
        help="Do not fail if some layers have not been initialized yet.",
    )
    args = parser.parse_args()

    cfg = get_storage_config(args.data_lake_root)
    spark = create_spark_session("IL15-Validate-Storage", include_kafka=False)
    try:
        report = validate_all_layers(spark, cfg, require_all_layers=not args.allow_partial)
        print(json.dumps(report, indent=2, default=str))
        if report["status"] != "PASS":
            sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
