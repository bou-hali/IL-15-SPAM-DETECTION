"""Bronze -> Silver transformation: cleaning, normalization, typing, deduplication, and DLQ."""

from __future__ import annotations

import argparse
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Tuple

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

from configs.spark_config import create_spark_session
from configs.storage_config import (
    SILVER_SCHEMA,
    StorageConfig,
    VALID_LABELS,
    VALID_SOURCES,
    get_silver_hudi_options,
    get_storage_config,
)
from scripts.hudi_operations import read_hudi_table, table_exists, upsert_records


def _build_logger(logs_dir: str) -> logging.Logger:
    """Configure console and file logging for Bronze-to-Silver processing."""
    Path(logs_dir).mkdir(parents=True, exist_ok=True)
    log = logging.getLogger("bronze_to_silver")
    log.setLevel(logging.INFO)
    log.propagate = False
    if not log.handlers:
        fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s - %(message)s")
        sh = logging.StreamHandler()
        sh.setFormatter(fmt)
        fh = logging.FileHandler(Path(logs_dir) / "bronze_to_silver.log", encoding="utf-8")
        fh.setFormatter(fmt)
        log.addHandler(sh)
        log.addHandler(fh)
    return log


def _empty_to_null(col_expr: F.Column) -> F.Column:
    """Trim string column and convert empty/whitespace-only strings to SQL NULL."""
    trimmed = F.trim(col_expr)
    return F.when(trimmed.isNull() | (trimmed == ""), F.lit(None).cast("string")).otherwise(trimmed)


def _normalize_text(col_expr: F.Column) -> F.Column:
    """Collapse consecutive whitespace characters into single spaces and trim edges."""
    collapsed = F.regexp_replace(col_expr, r"\s+", " ")
    return _empty_to_null(collapsed)


def transform_bronze_to_silver(bronze_df: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Clean, normalize, type-cast, and deduplicate Bronze records.

    Returns (valid_silver_df, invalid_silver_dlq_df).
    Strict domain rule: never invent 'spam' or 'ham'; unknown/missing labels become NULL.
    """
    valid_sources_list = list(VALID_SOURCES)
    valid_labels_list = list(VALID_LABELS)

    cleaned = (
        bronze_df.withColumn("clean_message_id", _empty_to_null(F.col("message_id")))
        .withColumn("clean_source", F.lower(_empty_to_null(F.col("source"))))
        .withColumn("clean_sender", _empty_to_null(F.col("sender")))
        .withColumn("clean_recipient", _empty_to_null(F.col("recipient")))
        .withColumn("clean_subject", _normalize_text(F.col("subject")))
        .withColumn("clean_text", _normalize_text(F.col("text")))
        .withColumn("raw_label_norm", F.lower(_empty_to_null(F.col("label"))))
        .withColumn(
            "clean_label",
            F.when(F.col("raw_label_norm").isin(valid_labels_list), F.col("raw_label_norm"))
            .otherwise(F.lit(None).cast("string")),
        )
        .withColumn("parsed_event_time", F.to_timestamp(_empty_to_null(F.col("event_time"))))
        .withColumn("parsed_ingestion_time", F.to_timestamp(_empty_to_null(F.col("ingestion_time"))))
    )

    error_reason = (
        F.when(F.col("clean_message_id").isNull(), F.lit("MISSING_OR_EMPTY_MESSAGE_ID"))
        .when(
            F.col("clean_source").isNull() | (~F.col("clean_source").isin(valid_sources_list)),
            F.lit("INVALID_OR_MISSING_SOURCE"),
        )
        .when(F.col("clean_text").isNull(), F.lit("EMPTY_TEXT_AFTER_CLEANING"))
        .when(F.col("parsed_ingestion_time").isNull(), F.lit("INVALID_INGESTION_TIME"))
        .otherwise(F.lit(None).cast("string"))
    )

    annotated = cleaned.withColumn("error_reason", error_reason)

    invalid_df = annotated.filter(F.col("error_reason").isNotNull()).select(
        F.col("message_id"),
        F.col("source"),
        F.col("text"),
        F.col("ingestion_time"),
        F.col("error_reason"),
        F.current_timestamp().alias("detected_at"),
    )

    valid_candidates = annotated.filter(F.col("error_reason").isNull())

    # Intra-batch deduplication keeping the latest ingestion_time per message_id
    order_cols = [F.col("parsed_ingestion_time").desc()]
    if "bronze_ingested_at" in bronze_df.columns:
        order_cols.append(F.col("bronze_ingested_at").desc_nulls_last())
    dedup_window = Window.partitionBy("clean_message_id").orderBy(*order_cols)

    deduplicated = (
        valid_candidates.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    silver_df = deduplicated.select(
        F.col("clean_message_id").alias("message_id"),
        F.col("clean_source").alias("source"),
        F.col("clean_sender").alias("sender"),
        F.col("clean_recipient").alias("recipient"),
        F.col("clean_subject").alias("subject"),
        F.col("clean_text").alias("text"),
        F.length(F.col("clean_text")).cast(IntegerType()).alias("text_length"),
        F.col("clean_label").alias("label"),
        F.col("clean_label").isNotNull().alias("is_labeled"),
        F.col("parsed_event_time").alias("event_time"),
        F.col("parsed_ingestion_time").alias("ingestion_time"),
        F.to_date(F.col("parsed_ingestion_time")).alias("ingestion_date"),
        F.current_timestamp().alias("silver_processed_at"),
    )

    # Enforce exact SILVER_SCHEMA column ordering and types
    ordered_cols = [F.col(field.name).cast(field.dataType).alias(field.name) for field in SILVER_SCHEMA.fields]
    return silver_df.select(*ordered_cols), invalid_df


def run_bronze_to_silver(
    spark: SparkSession,
    config: StorageConfig,
) -> Dict[str, int]:
    """Read Bronze Hudi table, transform to Silver, write invalid rows to DLQ, and upsert Silver."""
    log = _build_logger(config.logs_dir)

    if not table_exists(config.bronze_base_path):
        raise FileNotFoundError(f"Bronze Hudi table not found at: {config.bronze_base_path}")

    bronze_df = read_hudi_table(spark, config.bronze_base_path)
    bronze_count = bronze_df.count()
    if bronze_count == 0:
        log.info("Bronze table is empty; skipping Silver transformation.")
        return {"bronze_count": 0, "silver_written": 0, "dlq_count": 0}

    silver_df, invalid_df = transform_bronze_to_silver(bronze_df)
    silver_df.cache()
    invalid_df.cache()

    try:
        silver_count = silver_df.count()
        dlq_count = invalid_df.count()

        if dlq_count > 0:
            run_tag = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            dlq_run_dir = str(Path(config.dlq_silver_path) / f"run_{run_tag}")
            invalid_df.write.mode("overwrite").json(dlq_run_dir)
            reasons = [r["error_reason"] for r in invalid_df.select("error_reason").distinct().collect()]
            log.warning(
                "Silver transformation rejected %d record(s) to %s. Reasons: %s",
                dlq_count,
                dlq_run_dir,
                reasons,
            )

        if silver_count > 0:
            silver_opts = get_silver_hudi_options(config, operation="upsert")
            upsert_records(silver_df, config.silver_base_path, silver_opts, mode="append")
            log.info(
                "Upserted %d cleaned record(s) into Silver (%s).",
                silver_count,
                config.silver_base_path,
            )

        return {
            "bronze_count": bronze_count,
            "silver_written": silver_count,
            "dlq_count": dlq_count,
        }
    finally:
        silver_df.unpersist()
        invalid_df.unpersist()


def main() -> None:
    parser = argparse.ArgumentParser(description="Transform Bronze Hudi table into Silver Hudi table.")
    parser.add_argument("--data-lake-root", default=None, help="Override data-lake root directory.")
    args = parser.parse_args()

    cfg = get_storage_config(args.data_lake_root)
    spark = create_spark_session("IL15-Bronze-To-Silver", include_kafka=False)
    try:
        summary = run_bronze_to_silver(spark, cfg)
        print(summary)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
