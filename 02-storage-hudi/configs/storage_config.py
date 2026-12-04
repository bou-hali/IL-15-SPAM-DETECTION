"""Centralized storage, Medallion paths, schemas, and Apache Hudi options."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Tuple

from dotenv import load_dotenv
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

MODULE_ROOT = Path(__file__).resolve().parent.parent
REPO_ROOT = MODULE_ROOT.parent

# Load root .env if present without overriding explicit container env vars
_root_env = REPO_ROOT / ".env"
if _root_env.exists():
    load_dotenv(dotenv_path=_root_env, override=False)

# Strict domain values from docs/schemas/message_schema.json
VALID_SOURCES: Tuple[str, ...] = ("sms_spam_collection", "enron_email_dataset")
VALID_LABELS: Tuple[str, ...] = ("spam", "ham")


# Schema of the raw JSON payload arriving from the Kafka 'messages' topic
BRONZE_MESSAGE_JSON_SCHEMA = StructType(
    [
        StructField("message_id", StringType(), nullable=True),
        StructField("source", StringType(), nullable=True),
        StructField("sender", StringType(), nullable=True),
        StructField("recipient", StringType(), nullable=True),
        StructField("subject", StringType(), nullable=True),
        StructField("text", StringType(), nullable=True),
        StructField("label", StringType(), nullable=True),
        StructField("event_time", StringType(), nullable=True),
        StructField("ingestion_time", StringType(), nullable=True),
    ]
)

# Normalized and typed schema for silver_messages
SILVER_SCHEMA = StructType(
    [
        StructField("message_id", StringType(), nullable=False),
        StructField("source", StringType(), nullable=False),
        StructField("sender", StringType(), nullable=True),
        StructField("recipient", StringType(), nullable=True),
        StructField("subject", StringType(), nullable=True),
        StructField("text", StringType(), nullable=False),
        StructField("text_length", IntegerType(), nullable=False),
        StructField("label", StringType(), nullable=True),
        StructField("is_labeled", BooleanType(), nullable=False),
        StructField("event_time", TimestampType(), nullable=True),
        StructField("ingestion_time", TimestampType(), nullable=False),
        StructField("ingestion_date", DateType(), nullable=False),
        StructField("silver_processed_at", TimestampType(), nullable=False),
    ]
)

# Descriptive analytics & data quality schema for gold_message_statistics
GOLD_SCHEMA = StructType(
    [
        StructField("stat_id", StringType(), nullable=False),
        StructField("stat_date", StringType(), nullable=False),
        StructField("source", StringType(), nullable=False),
        StructField("label_category", StringType(), nullable=False),
        StructField("message_count", LongType(), nullable=False),
        StructField("total_messages_for_source_date", LongType(), nullable=False),
        StructField("avg_text_length", DoubleType(), nullable=False),
        StructField("missing_event_time_count", LongType(), nullable=False),
        StructField("missing_sender_count", LongType(), nullable=False),
        StructField("missing_subject_count", LongType(), nullable=False),
        StructField("computed_at", TimestampType(), nullable=False),
    ]
)


@dataclass(frozen=True)
class StorageConfig:
    """Configuration values for Kafka ingestion and Hudi Medallion layers."""

    data_lake_root: str
    # Kafka settings (aligned with .env.example)
    kafka_bootstrap_servers: str
    kafka_topic_messages: str
    kafka_auto_offset_reset: str
    kafka_consumer_group: str
    # Bronze settings (aligned with .env.example)
    bronze_base_path: str
    bronze_table_name: str
    bronze_storage_type: str
    bronze_record_key: str
    bronze_partition_field: str
    bronze_precombine_field: str
    # Silver settings
    silver_base_path: str
    silver_table_name: str
    silver_storage_type: str
    silver_record_key: str
    silver_partition_field: str
    silver_precombine_field: str
    # Gold settings
    gold_base_path: str
    gold_table_name: str
    gold_storage_type: str
    gold_record_key: str
    gold_partition_field: str
    gold_precombine_field: str
    # Operational directories
    checkpoint_bronze_path: str
    dlq_bronze_path: str
    dlq_silver_path: str
    logs_dir: str
    # Hudi tuning & retention
    shuffle_parallelism: int
    cleaner_commits_retained: int
    archive_min_commits: int
    archive_max_commits: int


def get_storage_config(data_lake_root_override: str | None = None) -> StorageConfig:
    """Build a StorageConfig instance from environment variables and defaults."""
    default_root = str(MODULE_ROOT / "data-lake")
    use_override = data_lake_root_override is not None
    data_lake_root = (
        data_lake_root_override
        or os.getenv("DATA_LAKE_ROOT")
        or ("/opt/data-lake" if Path("/opt/data-lake").exists() else default_root)
    ).rstrip("/")

    kafka_bootstrap = (
        os.getenv("KAFKA_INTERNAL_BROKER")
        or os.getenv("KAFKA_BOOTSTRAP_SERVERS")
        or os.getenv("KAFKA_BROKER")
        or "kafka:29092"
    )

    def _path(env_var: str, relative: str) -> str:
        if use_override:
            return f"{data_lake_root}/{relative}"
        return os.getenv(env_var, f"{data_lake_root}/{relative}")

    return StorageConfig(
        data_lake_root=data_lake_root,
        kafka_bootstrap_servers=kafka_bootstrap,
        kafka_topic_messages=os.getenv("KAFKA_TOPIC_MESSAGES", "messages"),
        kafka_auto_offset_reset=os.getenv("KAFKA_AUTO_OFFSET_RESET", "earliest"),
        kafka_consumer_group=os.getenv("KAFKA_CONSUMER_GROUP_HUDI", "hudi-storage-group"),
        bronze_base_path=_path("HUDI_BASE_PATH", "bronze/messages"),
        bronze_table_name=os.getenv("HUDI_TABLE_NAME", "bronze_messages"),
        bronze_storage_type=os.getenv("HUDI_STORAGE_TYPE", "COPY_ON_WRITE"),
        bronze_record_key=os.getenv("HUDI_RECORD_KEY_FIELD", "message_id"),
        bronze_partition_field=os.getenv("HUDI_PARTITION_FIELD", "source"),
        bronze_precombine_field=os.getenv("HUDI_PRECOMBINE_FIELD", "ingestion_time"),
        silver_base_path=_path("HUDI_SILVER_BASE_PATH", "silver/messages"),
        silver_table_name=os.getenv("HUDI_SILVER_TABLE_NAME", "silver_messages"),
        silver_storage_type=os.getenv("HUDI_SILVER_STORAGE_TYPE", "COPY_ON_WRITE"),
        silver_record_key="message_id",
        silver_partition_field="source",
        silver_precombine_field="ingestion_time",
        gold_base_path=_path("HUDI_GOLD_BASE_PATH", "gold/message_statistics"),
        gold_table_name=os.getenv("HUDI_GOLD_TABLE_NAME", "gold_message_statistics"),
        gold_storage_type=os.getenv("HUDI_GOLD_STORAGE_TYPE", "COPY_ON_WRITE"),
        gold_record_key="stat_id",
        gold_partition_field="source",
        gold_precombine_field="computed_at",
        checkpoint_bronze_path=_path("HUDI_BRONZE_CHECKPOINT_PATH", "checkpoints/kafka_to_bronze"),
        dlq_bronze_path=_path("HUDI_DLQ_BRONZE_PATH", "dlq/bronze"),
        dlq_silver_path=_path("HUDI_DLQ_SILVER_PATH", "dlq/silver"),
        logs_dir=_path("HUDI_LOGS_DIR", "logs"),
        shuffle_parallelism=int(os.getenv("HUDI_SHUFFLE_PARALLELISM", "2")),
        cleaner_commits_retained=int(os.getenv("HUDI_CLEANER_COMMITS_RETAINED", "10")),
        archive_min_commits=int(os.getenv("HUDI_ARCHIVE_MIN_COMMITS", "20")),
        archive_max_commits=int(os.getenv("HUDI_ARCHIVE_MAX_COMMITS", "30")),
    )


def _base_hudi_options(
    table_name: str,
    table_type: str,
    record_key: str,
    precombine_field: str,
    partition_field: str,
    operation: str,
    config: StorageConfig,
    use_global_index: bool = True,
) -> Dict[str, str]:
    """Build shared Apache Hudi write options for COPY_ON_WRITE Parquet tables."""
    options: Dict[str, str] = {
        "hoodie.table.name": table_name,
        "hoodie.datasource.write.table.type": table_type,
        "hoodie.table.base.file.format": "PARQUET",
        "hoodie.datasource.write.recordkey.field": record_key,
        "hoodie.datasource.write.precombine.field": precombine_field,
        "hoodie.payload.ordering.field": precombine_field,
        "hoodie.datasource.write.payload.class": "org.apache.hudi.common.model.DefaultHoodieRecordPayload",
        "hoodie.datasource.write.partitionpath.field": partition_field,
        "hoodie.datasource.write.operation": operation,
        "hoodie.datasource.write.hive_style_partitioning": "true",
        "hoodie.combine.before.insert": "true",
        "hoodie.combine.before.upsert": "true",
        "hoodie.insert.shuffle.parallelism": str(config.shuffle_parallelism),
        "hoodie.upsert.shuffle.parallelism": str(config.shuffle_parallelism),
        "hoodie.bulkinsert.shuffle.parallelism": str(config.shuffle_parallelism),
        # Metadata & retention separated cleanly so Time Travel stays intact
        "hoodie.metadata.enable": "true",
        "hoodie.clean.automatic": "true",
        "hoodie.cleaner.policy": "KEEP_LATEST_COMMITS",
        "hoodie.cleaner.commits.retained": str(config.cleaner_commits_retained),
        "hoodie.keep.min.commits": str(config.archive_min_commits),
        "hoodie.keep.max.commits": str(config.archive_max_commits),
    }

    if use_global_index:
        # Enforces global uniqueness of recordKey across all partitions (e.g. same message_id with a changed source)
        options["hoodie.index.type"] = "GLOBAL_SIMPLE"
        options["hoodie.simple.index.update.partition.path"] = "true"
    else:
        options["hoodie.index.type"] = "SIMPLE"

    return options


def get_bronze_hudi_options(
    config: StorageConfig | None = None,
    operation: str = "upsert",
) -> Dict[str, str]:
    """Return Apache Hudi options for the bronze_messages table."""
    cfg = config or get_storage_config()
    return _base_hudi_options(
        table_name=cfg.bronze_table_name,
        table_type=cfg.bronze_storage_type,
        record_key=cfg.bronze_record_key,
        precombine_field=cfg.bronze_precombine_field,
        partition_field=cfg.bronze_partition_field,
        operation=operation,
        config=cfg,
        use_global_index=True,
    )


def get_silver_hudi_options(
    config: StorageConfig | None = None,
    operation: str = "upsert",
) -> Dict[str, str]:
    """Return Apache Hudi options for the silver_messages table."""
    cfg = config or get_storage_config()
    return _base_hudi_options(
        table_name=cfg.silver_table_name,
        table_type=cfg.silver_storage_type,
        record_key=cfg.silver_record_key,
        precombine_field=cfg.silver_precombine_field,
        partition_field=cfg.silver_partition_field,
        operation=operation,
        config=cfg,
        use_global_index=True,
    )


def get_gold_hudi_options(
    config: StorageConfig | None = None,
    operation: str = "upsert",
) -> Dict[str, str]:
    """Return Apache Hudi options for the gold_message_statistics table."""
    cfg = config or get_storage_config()
    return _base_hudi_options(
        table_name=cfg.gold_table_name,
        table_type=cfg.gold_storage_type,
        record_key=cfg.gold_record_key,
        precombine_field=cfg.gold_precombine_field,
        partition_field=cfg.gold_partition_field,
        operation=operation,
        config=cfg,
        use_global_index=False,
    )
