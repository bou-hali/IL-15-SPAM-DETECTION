"""Silver -> Gold aggregation job producing descriptive and data-quality statistics."""

from __future__ import annotations

import argparse
import logging
from pathlib import Path
from typing import Dict

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from configs.spark_config import create_spark_session
from configs.storage_config import (
    GOLD_SCHEMA,
    StorageConfig,
    get_gold_hudi_options,
    get_storage_config,
)
from scripts.hudi_operations import read_hudi_table, table_exists, upsert_records


def _build_logger(logs_dir: str) -> logging.Logger:
    """Configure console and file logging for Silver-to-Gold aggregation."""
    Path(logs_dir).mkdir(parents=True, exist_ok=True)
    log = logging.getLogger("silver_to_gold")
    log.setLevel(logging.INFO)
    log.propagate = False
    if not log.handlers:
        fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s - %(message)s")
        sh = logging.StreamHandler()
        sh.setFormatter(fmt)
        fh = logging.FileHandler(Path(logs_dir) / "silver_to_gold.log", encoding="utf-8")
        fh.setFormatter(fmt)
        log.addHandler(sh)
        log.addHandler(fh)
    return log


def compute_gold_statistics(silver_df: DataFrame) -> DataFrame:
    """Aggregate Silver messages by (stat_date, source, label_category).

    Note: These are descriptive and data-quality metrics from Silver; they do not
    represent ML classification predictions (owned by module 03-spark-ml).
    """
    base_df = silver_df.withColumn(
        "stat_date", F.date_format(F.col("ingestion_date"), "yyyy-MM-dd")
    ).withColumn(
        "label_category",
        F.coalesce(F.col("label"), F.lit("unlabeled")),
    )

    grouped = base_df.groupBy("stat_date", "source", "label_category").agg(
        F.count("*").cast("long").alias("message_count"),
        F.round(F.avg(F.col("text_length")), 2).cast("double").alias("avg_text_length"),
        F.sum(F.when(F.col("event_time").isNull(), 1).otherwise(0))
        .cast("long")
        .alias("missing_event_time_count"),
        F.sum(F.when(F.col("sender").isNull(), 1).otherwise(0))
        .cast("long")
        .alias("missing_sender_count"),
        F.sum(F.when(F.col("subject").isNull(), 1).otherwise(0))
        .cast("long")
        .alias("missing_subject_count"),
    )

    date_source_window = Window.partitionBy("stat_date", "source")

    gold_df = (
        grouped.withColumn(
            "total_messages_for_source_date",
            F.sum(F.col("message_count")).over(date_source_window).cast("long"),
        )
        .withColumn(
            "stat_id",
            F.concat_ws("|", F.col("stat_date"), F.col("source"), F.col("label_category")),
        )
        .withColumn("computed_at", F.current_timestamp())
    )

    ordered_cols = [
        F.col(field.name).cast(field.dataType).alias(field.name)
        for field in GOLD_SCHEMA.fields
    ]
    return gold_df.select(*ordered_cols)


def run_silver_to_gold(spark: SparkSession, config: StorageConfig) -> Dict[str, int]:
    """Read Silver Hudi table, compute descriptive statistics, and upsert into Gold Hudi."""
    log = _build_logger(config.logs_dir)

    if not table_exists(config.silver_base_path):
        raise FileNotFoundError(f"Silver Hudi table not found at: {config.silver_base_path}")

    silver_df = read_hudi_table(spark, config.silver_base_path)
    silver_count = silver_df.count()
    if silver_count == 0:
        log.info("Silver table is empty; skipping Gold aggregation.")
        return {"silver_count": 0, "gold_rows_written": 0}

    gold_df = compute_gold_statistics(silver_df)
    gold_df.cache()
    try:
        gold_count = gold_df.count()
        gold_opts = get_gold_hudi_options(config, operation="upsert")
        upsert_records(gold_df, config.gold_base_path, gold_opts, mode="append")
        log.info(
            "Upserted %d aggregate row(s) into Gold (%s) from %d Silver message(s).",
            gold_count,
            config.gold_base_path,
            silver_count,
        )
        return {"silver_count": silver_count, "gold_rows_written": gold_count}
    finally:
        gold_df.unpersist()


def main() -> None:
    parser = argparse.ArgumentParser(description="Aggregate Silver Hudi table into Gold statistics.")
    parser.add_argument("--data-lake-root", default=None, help="Override data-lake root directory.")
    args = parser.parse_args()

    cfg = get_storage_config(args.data_lake_root)
    spark = create_spark_session("IL15-Silver-To-Gold", include_kafka=False)
    try:
        summary = run_silver_to_gold(spark, cfg)
        print(summary)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
