"""Kafka -> Bronze Apache Hudi streaming ingestion with DLQ and checkpoint recovery."""

from __future__ import annotations

import argparse
import logging
from pathlib import Path
from typing import Callable, Dict, Optional, Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from configs.spark_config import create_spark_session
from configs.storage_config import (
    BRONZE_MESSAGE_JSON_SCHEMA,
    StorageConfig,
    VALID_SOURCES,
    get_bronze_hudi_options,
    get_storage_config,
)
from scripts.hudi_operations import upsert_records


def _build_logger(logs_dir: str) -> logging.Logger:
    """Configure console and file logging for Kafka-to-Bronze ingestion."""
    Path(logs_dir).mkdir(parents=True, exist_ok=True)
    log = logging.getLogger("kafka_to_bronze")
    log.setLevel(logging.INFO)
    log.propagate = False
    if not log.handlers:
        fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s - %(message)s")
        sh = logging.StreamHandler()
        sh.setFormatter(fmt)
        fh = logging.FileHandler(Path(logs_dir) / "kafka_to_bronze.log", encoding="utf-8")
        fh.setFormatter(fmt)
        log.addHandler(sh)
        log.addHandler(fh)
    return log


def split_valid_and_invalid_bronze(raw_df: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Parse raw Kafka payloads and split records into (valid_bronze_df, invalid_dlq_df)."""
    parsed_df = raw_df.withColumn(
        "parsed", F.from_json(F.col("raw_payload"), BRONZE_MESSAGE_JSON_SCHEMA)
    ).withColumn(
        "_json_root", F.get_json_object(F.col("raw_payload"), "$")
    )

    valid_sources_list = list(VALID_SOURCES)
    is_malformed_json = (
        F.col("parsed").isNull()
        | F.col("_json_root").isNull()
        | (~F.trim(F.col("raw_payload")).startswith("{"))
    )
    error_reason = (
        F.when(F.col("raw_payload").isNull() | (F.trim(F.col("raw_payload")) == ""), F.lit("EMPTY_PAYLOAD"))
        .when(is_malformed_json, F.lit("MALFORMED_JSON"))
        .when(
            F.col("parsed.message_id").isNull() | (F.trim(F.col("parsed.message_id")) == ""),
            F.lit("MISSING_MESSAGE_ID"),
        )
        .when(
            F.col("parsed.source").isNull()
            | (~F.lower(F.trim(F.col("parsed.source"))).isin(valid_sources_list)),
            F.lit("INVALID_OR_MISSING_SOURCE"),
        )
        .when(
            F.col("parsed.text").isNull() | (F.trim(F.col("parsed.text")) == ""),
            F.lit("MISSING_TEXT"),
        )
        .when(
            F.col("parsed.ingestion_time").isNull()
            | (F.trim(F.col("parsed.ingestion_time")) == ""),
            F.lit("MISSING_INGESTION_TIME"),
        )
        .otherwise(F.lit(None).cast("string"))
    )

    annotated_df = parsed_df.withColumn("error_reason", error_reason)

    valid_df = (
        annotated_df.filter(F.col("error_reason").isNull())
        .select(
            F.col("parsed.message_id").alias("message_id"),
            F.col("parsed.source").alias("source"),
            F.col("parsed.sender").alias("sender"),
            F.col("parsed.recipient").alias("recipient"),
            F.col("parsed.subject").alias("subject"),
            F.col("parsed.text").alias("text"),
            F.col("parsed.label").alias("label"),
            F.col("parsed.event_time").alias("event_time"),
            F.col("parsed.ingestion_time").alias("ingestion_time"),
            F.col("raw_payload"),
            F.col("kafka_topic"),
            F.col("kafka_partition"),
            F.col("kafka_offset"),
            F.current_timestamp().alias("bronze_ingested_at"),
        )
    )

    invalid_df = (
        annotated_df.filter(F.col("error_reason").isNotNull())
        .select(
            F.col("kafka_topic"),
            F.col("kafka_partition"),
            F.col("kafka_offset"),
            F.col("raw_payload"),
            F.col("error_reason"),
            F.current_timestamp().alias("detected_at"),
        )
    )

    return valid_df, invalid_df


def process_bronze_batch(
    batch_df: DataFrame,
    batch_id: int,
    config: StorageConfig,
    hudi_options: Dict[str, str],
    log: logging.Logger,
    on_after_hudi_write: Optional[Callable[[int], None]] = None,
) -> Dict[str, int]:
    """Process one micro-batch: route invalid records to DLQ and upsert valid records to Bronze Hudi."""
    if batch_df.rdd.isEmpty():
        return {"batch_id": batch_id, "valid_count": 0, "invalid_count": 0}

    valid_df, invalid_df = split_valid_and_invalid_bronze(batch_df)
    valid_df.cache()
    invalid_df.cache()

    try:
        valid_count = valid_df.count()
        invalid_count = invalid_df.count()

        if invalid_count > 0:
            # Deterministic batch directory + overwrite makes DLQ idempotent on Spark micro-batch replay
            dlq_batch_dir = str(Path(config.dlq_bronze_path) / f"batch_{batch_id}")
            invalid_df.write.mode("overwrite").json(dlq_batch_dir)
            reasons = [r["error_reason"] for r in invalid_df.select("error_reason").distinct().collect()]
            log.warning(
                "Batch %s: %d invalid message(s) routed to DLQ (%s). Reasons: %s",
                batch_id,
                invalid_count,
                dlq_batch_dir,
                reasons,
            )

        if valid_count > 0:
            upsert_records(valid_df, config.bronze_base_path, hudi_options, mode="append")
            log.info(
                "Batch %s: %d valid message(s) upserted into Bronze (%s).",
                batch_id,
                valid_count,
                config.bronze_base_path,
            )

        if on_after_hudi_write is not None:
            on_after_hudi_write(batch_id)

        return {"batch_id": batch_id, "valid_count": valid_count, "invalid_count": invalid_count}
    finally:
        valid_df.unpersist()
        invalid_df.unpersist()


def build_kafka_source_df(
    spark: SparkSession,
    config: StorageConfig,
    starting_offsets: str | None = None,
) -> DataFrame:
    """Create a Spark Structured Streaming DataFrame reading from the Kafka 'messages' topic."""
    offsets = starting_offsets or config.kafka_auto_offset_reset
    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.kafka_bootstrap_servers)
        .option("subscribe", config.kafka_topic_messages)
        .option("startingOffsets", offsets)
        .option("failOnDataLoss", "false")
        .load()
    )

    return kafka_df.select(
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("value").cast("string").alias("raw_payload"),
    )


def run_kafka_to_bronze(
    spark: SparkSession,
    config: StorageConfig,
    available_now: bool = False,
    processing_time: str = "5 seconds",
    starting_offsets: str | None = None,
    await_termination: bool = True,
    on_after_hudi_write: Optional[Callable[[int], None]] = None,
) -> StreamingQuery:
    """Launch Spark Structured Streaming ingestion from Kafka to Hudi bronze_messages."""
    log = _build_logger(config.logs_dir)
    Path(config.checkpoint_bronze_path).mkdir(parents=True, exist_ok=True)
    Path(config.dlq_bronze_path).mkdir(parents=True, exist_ok=True)

    hudi_options = get_bronze_hudi_options(config, operation="upsert")
    source_df = build_kafka_source_df(spark, config, starting_offsets=starting_offsets)

    def _foreach_batch(batch_df: DataFrame, batch_id: int) -> None:
        process_bronze_batch(
            batch_df=batch_df,
            batch_id=batch_id,
            config=config,
            hudi_options=hudi_options,
            log=log,
            on_after_hudi_write=on_after_hudi_write,
        )

    writer = (
        source_df.writeStream.foreachBatch(_foreach_batch)
        .option("checkpointLocation", config.checkpoint_bronze_path)
        .queryName("kafka_to_bronze_hudi")
    )

    if available_now:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=processing_time)

    log.info(
        "Starting Kafka -> Bronze stream (brokers=%s, topic=%s, checkpoint=%s, available_now=%s)",
        config.kafka_bootstrap_servers,
        config.kafka_topic_messages,
        config.checkpoint_bronze_path,
        available_now,
    )
    query = writer.start()
    if await_termination:
        query.awaitTermination()
    return query


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest Kafka 'messages' topic into Bronze Hudi.")
    parser.add_argument("--data-lake-root", default=None, help="Override data-lake root directory.")
    parser.add_argument(
        "--available-now",
        action="store_true",
        help="Process all currently available Kafka messages and stop cleanly.",
    )
    parser.add_argument(
        "--processing-time",
        default="5 seconds",
        help="Micro-batch trigger interval in continuous mode.",
    )
    parser.add_argument(
        "--starting-offsets",
        default=None,
        help="Kafka startingOffsets on initial run (e.g., earliest or latest).",
    )
    args = parser.parse_args()

    cfg = get_storage_config(args.data_lake_root)
    spark = create_spark_session("IL15-Kafka-To-Bronze", include_kafka=True)
    try:
        run_kafka_to_bronze(
            spark=spark,
            config=cfg,
            available_now=args.available_now,
            processing_time=args.processing_time,
            starting_offsets=args.starting_offsets,
            await_termination=True,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
