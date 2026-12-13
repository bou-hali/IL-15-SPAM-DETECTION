"""Unit tests for SparkSession defaults and persistent checkpoint configuration."""

from __future__ import annotations

import inspect

from configs.ml_config import get_ml_config
from configs.spark_config import create_spark_session


def test_create_spark_session_defaults_include_kafka_false():
    """Verify Phase 1/2 SparkSession factory disables Kafka connector by default."""
    sig = inspect.signature(create_spark_session)
    assert sig.parameters["include_kafka"].default is False


def test_ml_config_rejects_ephemeral_tmp_checkpoint_dir(monkeypatch, tmp_path):
    """Verify /tmp SPARK_CHECKPOINT_DIR from root .env.example falls back to persistent storage."""
    monkeypatch.setenv("DATA_LAKE_ROOT", str(tmp_path))
    monkeypatch.setenv("SPARK_CHECKPOINT_DIR", "/tmp/spark-checkpoints/spam-streaming")

    cfg = get_ml_config()
    assert cfg.checkpoint_dir == f"{str(tmp_path).rstrip('/')}/checkpoints/spark_ml_streaming"

    custom_persistent = "/opt/data-lake/checkpoints/custom_spark_ml"
    monkeypatch.setenv("SPARK_CHECKPOINT_DIR", custom_persistent)
    cfg_custom = get_ml_config()
    assert cfg_custom.checkpoint_dir == custom_persistent
