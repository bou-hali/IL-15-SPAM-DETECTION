"""Compatibility contract tests for the Gold ML predictions Hudi table (gold/ml_predictions)."""

from __future__ import annotations

from pathlib import Path

from configs.ml_config import (
    GOLD_PREDICTIONS_SCHEMA,
    get_gold_predictions_hudi_options,
    get_ml_config,
)
from tests.conftest import d, ts


def test_gold_ml_predictions_path_and_hudi_options_compatible_with_module_02(spark, tmp_path):
    """Verify gold/ml_predictions writes/upserts cleanly as Hudi COW Parquet without colliding with gold/message_statistics."""
    cfg = get_ml_config(str(tmp_path))

    assert cfg.gold_predictions_base_path.endswith("/gold/ml_predictions")
    assert cfg.gold_predictions_table_name == "gold_ml_predictions"
    assert Path(cfg.gold_predictions_base_path) != Path(str(tmp_path)) / "gold" / "message_statistics"

    opts = get_gold_predictions_hudi_options(cfg, operation="upsert")
    assert opts["hoodie.datasource.write.table.type"] == "COPY_ON_WRITE"
    assert opts["hoodie.table.base.file.format"] == "PARQUET"
    assert opts["hoodie.datasource.write.recordkey.field"] == "message_id"
    assert opts["hoodie.datasource.write.partitionpath.field"] == "source"
    assert opts["hoodie.datasource.write.hive_style_partitioning"] == "true"

    sample = [
        (
            "pred-1",
            "enron_email_dataset",
            "phillip.allen@enron.com",
            "ina.rangel@enron.com",
            "Schedule",
            "Please review attached schedule.",
            32,
            None,
            False,
            0,
            "ham",
            0.08,
            0.92,
            0.92,
            "LogisticRegression",
            "v1",
            ts(2001, 10, 16, 14, 32),
            ts(2026, 12, 1, 10, 2),
            ts(2026, 12, 1, 10, 5),
            d(2026, 12, 1),
        )
    ]

    df = spark.createDataFrame(sample, schema=GOLD_PREDICTIONS_SCHEMA)
    df.write.format("hudi").options(**opts).mode("overwrite").save(cfg.gold_predictions_base_path)

    # Idempotent replay upsert on the same message_id
    updated = [
        (
            "pred-1",
            "enron_email_dataset",
            "phillip.allen@enron.com",
            "ina.rangel@enron.com",
            "Schedule",
            "Please review attached schedule.",
            32,
            None,
            False,
            0,
            "ham",
            0.05,
            0.95,
            0.95,
            "LogisticRegression",
            "v1",
            ts(2001, 10, 16, 14, 32),
            ts(2026, 12, 1, 10, 2),
            ts(2026, 12, 1, 10, 6),
            d(2026, 12, 1),
        )
    ]
    spark.createDataFrame(updated, schema=GOLD_PREDICTIONS_SCHEMA).write.format("hudi").options(**opts).mode("append").save(
        cfg.gold_predictions_base_path
    )

    read_back = spark.read.format("hudi").load(cfg.gold_predictions_base_path).collect()
    assert len(read_back) == 1
    assert read_back[0]["confidence"] == 0.95
    assert (Path(cfg.gold_predictions_base_path) / "source=enron_email_dataset").is_dir()
