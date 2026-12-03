"""Shared pytest fixtures and Hudi test helpers for 03-spark-ml."""

from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Dict, List, Tuple

import pytest
from pyspark.sql import DataFrame, SparkSession

from configs.ml_config import EXPECTED_SILVER_SCHEMA
from configs.spark_config import create_spark_session


def silver_hudi_write_options(operation: str = "upsert") -> Dict[str, str]:
    """Return Hudi COPY_ON_WRITE options matching 02-storage-hudi silver_messages."""
    return {
        "hoodie.table.name": "silver_messages",
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.table.base.file.format": "PARQUET",
        "hoodie.datasource.write.recordkey.field": "message_id",
        "hoodie.datasource.write.precombine.field": "ingestion_time",
        "hoodie.payload.ordering.field": "ingestion_time",
        "hoodie.datasource.write.payload.class": "org.apache.hudi.common.model.DefaultHoodieRecordPayload",
        "hoodie.datasource.write.partitionpath.field": "source",
        "hoodie.datasource.write.operation": operation,
        "hoodie.datasource.write.hive_style_partitioning": "true",
        "hoodie.insert.shuffle.parallelism": "2",
        "hoodie.upsert.shuffle.parallelism": "2",
        "hoodie.index.type": "GLOBAL_SIMPLE",
        "hoodie.simple.index.update.partition.path": "true",
    }


def write_silver_hudi_table(
    spark: SparkSession,
    base_path: str,
    rows: List[Tuple],
    mode: str = "overwrite",
) -> DataFrame:
    """Create or append rows into a Hudi silver_messages table using EXPECTED_SILVER_SCHEMA."""
    df = spark.createDataFrame(rows, schema=EXPECTED_SILVER_SCHEMA)
    df.write.format("hudi").options(**silver_hudi_write_options()).mode(mode).save(base_path)
    return df


def ts(year: int, month: int, day: int, hour: int = 12, minute: int = 0) -> datetime:
    """Create a UTC datetime for Spark TimestampType test fixtures."""
    return datetime(year, month, day, hour, minute, 0, tzinfo=timezone.utc)


def d(year: int, month: int, day: int) -> date:
    """Create a date object for Spark DateType test fixtures."""
    return date(year, month, day)


@pytest.fixture(scope="session")
def spark():
    """Single session-wide SparkSession configured with Apache Hudi 0.15.0."""
    session = create_spark_session("il15-spark-ml-pytest-suite", include_kafka=False)
    yield session
    session.stop()
