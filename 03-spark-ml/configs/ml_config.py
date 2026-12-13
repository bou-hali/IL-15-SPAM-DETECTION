"""Centralized paths, Silver/Gold Hudi schemas, and configuration for 03-spark-ml."""

from __future__ import annotations

import logging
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

# Strict domain values aligned with docs/schemas/message_schema.json and Module 02
VALID_SOURCES: Tuple[str, ...] = ("sms_spam_collection", "enron_email_dataset")
VALID_LABELS: Tuple[str, ...] = ("spam", "ham")
LABEL_TO_INDEX: Dict[str, float] = {"ham": 0.0, "spam": 1.0}

# Exact expected schema of silver_messages produced by 02-storage-hudi
EXPECTED_SILVER_SCHEMA = StructType(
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

# Schema for the Gold ML predictions Hudi table (<DATA_LAKE_ROOT>/gold/ml_predictions)
GOLD_PREDICTIONS_SCHEMA = StructType(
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
        StructField("prediction", IntegerType(), nullable=False),
        StructField("predicted_label", StringType(), nullable=False),
        StructField("spam_probability", DoubleType(), nullable=False),
        StructField("ham_probability", DoubleType(), nullable=False),
        StructField("confidence", DoubleType(), nullable=False),
        StructField("model_name", StringType(), nullable=False),
        StructField("model_version", StringType(), nullable=False),
        StructField("event_time", TimestampType(), nullable=True),
        StructField("ingestion_time", TimestampType(), nullable=False),
        StructField("predicted_at", TimestampType(), nullable=False),
        StructField("prediction_date", DateType(), nullable=False),
    ]
)


@dataclass(frozen=True)
class MLConfig:
    """Configuration settings for batch exploration/training and streaming ML inference."""

    data_lake_root: str
    silver_base_path: str
    silver_table_name: str
    gold_predictions_base_path: str
    gold_predictions_table_name: str
    gold_predictions_storage_type: str
    gold_predictions_record_key: str
    gold_predictions_partition_field: str
    gold_predictions_precombine_field: str
    model_path: str
    metrics_path: str
    checkpoint_dir: str
    kafka_bootstrap_servers: str
    kafka_topic_messages: str
    kafka_consumer_group: str
    shuffle_parallelism: int
    cleaner_commits_retained: int
    archive_min_commits: int
    archive_max_commits: int


_logger = logging.getLogger(__name__)


def _resolve_persistent_checkpoint_dir(data_lake_root: str, use_override: bool) -> str:
    """Resolve a persistent checkpoint directory, refusing ephemeral /tmp paths from .env."""
    default_persistent = f"{data_lake_root}/checkpoints/spark_ml_streaming"
    if use_override:
        return default_persistent

    env_checkpoint = os.getenv("SPARK_CHECKPOINT_DIR")
    if not env_checkpoint:
        return default_persistent

    normalized = env_checkpoint.strip().replace("\\", "/")
    if normalized == "/tmp" or normalized.startswith("/tmp/"):
        _logger.warning(
            "Ignoring ephemeral SPARK_CHECKPOINT_DIR='%s'; using persistent path '%s'.",
            env_checkpoint,
            default_persistent,
        )
        return default_persistent
    return env_checkpoint


def get_ml_config(data_lake_root_override: str | None = None) -> MLConfig:
    """Build an MLConfig instance from environment variables and project defaults."""
    fallback_local_root = str(REPO_ROOT / "02-storage-hudi" / "data-lake")
    use_override = data_lake_root_override is not None
    data_lake_root = (
        data_lake_root_override
        or os.getenv("DATA_LAKE_ROOT")
        or ("/opt/data-lake" if Path("/opt/data-lake").exists() else fallback_local_root)
    ).rstrip("/")

    def _lake_path(env_var: str, relative: str) -> str:
        if use_override:
            return f"{data_lake_root}/{relative}"
        return os.getenv(env_var, f"{data_lake_root}/{relative}")

    kafka_bootstrap = (
        os.getenv("KAFKA_INTERNAL_BROKER")
        or os.getenv("KAFKA_BOOTSTRAP_SERVERS")
        or os.getenv("KAFKA_BROKER")
        or "kafka:29092"
    )

    return MLConfig(
        data_lake_root=data_lake_root,
        silver_base_path=_lake_path("HUDI_SILVER_BASE_PATH", "silver/messages"),
        silver_table_name=os.getenv("HUDI_SILVER_TABLE_NAME", "silver_messages"),
        gold_predictions_base_path=_lake_path("HUDI_GOLD_PREDICTIONS_BASE_PATH", "gold/ml_predictions"),
        gold_predictions_table_name=os.getenv("HUDI_GOLD_PREDICTIONS_TABLE_NAME", "gold_ml_predictions"),
        gold_predictions_storage_type=os.getenv("HUDI_GOLD_PREDICTIONS_STORAGE_TYPE", "COPY_ON_WRITE"),
        gold_predictions_record_key="message_id",
        gold_predictions_partition_field="source",
        gold_predictions_precombine_field="ingestion_time",
        model_path=os.getenv(
            "SPARK_ML_MODEL_PATH",
            str(MODULE_ROOT / "models" / "spam_classifier_pipeline"),
        ),
        metrics_path=os.getenv(
            "SPARK_ML_METRICS_PATH",
            str(MODULE_ROOT / "models" / "metrics.json"),
        ),
        checkpoint_dir=_resolve_persistent_checkpoint_dir(data_lake_root, use_override),
        kafka_bootstrap_servers=kafka_bootstrap,
        kafka_topic_messages=os.getenv("KAFKA_TOPIC_MESSAGES", "messages"),
        kafka_consumer_group=os.getenv("KAFKA_CONSUMER_GROUP_SPARK", "spark-streaming-group"),
        shuffle_parallelism=int(os.getenv("HUDI_SHUFFLE_PARALLELISM", "2")),
        cleaner_commits_retained=int(os.getenv("HUDI_CLEANER_COMMITS_RETAINED", "10")),
        archive_min_commits=int(os.getenv("HUDI_ARCHIVE_MIN_COMMITS", "20")),
        archive_max_commits=int(os.getenv("HUDI_ARCHIVE_MAX_COMMITS", "30")),
    )


def get_gold_predictions_hudi_options(
    config: MLConfig | None = None,
    operation: str = "upsert",
) -> Dict[str, str]:
    """Return Apache Hudi COPY_ON_WRITE options for gold_ml_predictions aligned with Module 02."""
    cfg = config or get_ml_config()
    return {
        "hoodie.table.name": cfg.gold_predictions_table_name,
        "hoodie.datasource.write.table.type": cfg.gold_predictions_storage_type,
        "hoodie.table.base.file.format": "PARQUET",
        "hoodie.datasource.write.recordkey.field": cfg.gold_predictions_record_key,
        "hoodie.datasource.write.precombine.field": cfg.gold_predictions_precombine_field,
        "hoodie.payload.ordering.field": cfg.gold_predictions_precombine_field,
        "hoodie.datasource.write.payload.class": "org.apache.hudi.common.model.DefaultHoodieRecordPayload",
        "hoodie.datasource.write.partitionpath.field": cfg.gold_predictions_partition_field,
        "hoodie.datasource.write.operation": operation,
        "hoodie.datasource.write.hive_style_partitioning": "true",
        "hoodie.combine.before.insert": "true",
        "hoodie.combine.before.upsert": "true",
        "hoodie.insert.shuffle.parallelism": str(cfg.shuffle_parallelism),
        "hoodie.upsert.shuffle.parallelism": str(cfg.shuffle_parallelism),
        "hoodie.bulkinsert.shuffle.parallelism": str(cfg.shuffle_parallelism),
        "hoodie.metadata.enable": "true",
        "hoodie.clean.automatic": "true",
        "hoodie.cleaner.policy": "KEEP_LATEST_COMMITS",
        "hoodie.cleaner.commits.retained": str(cfg.cleaner_commits_retained),
        "hoodie.keep.min.commits": str(cfg.archive_min_commits),
        "hoodie.keep.max.commits": str(cfg.archive_max_commits),
        "hoodie.index.type": "GLOBAL_SIMPLE",
        "hoodie.simple.index.update.partition.path": "true",
    }
