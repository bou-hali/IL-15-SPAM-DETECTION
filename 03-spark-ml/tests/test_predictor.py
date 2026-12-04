"""Unit tests for Phase 2 predictor aligned with Module 02 contract (no fake data)."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest
from pyspark.ml.linalg import VectorUDT
from pyspark.sql.types import BooleanType, DoubleType, StringType, StructField, StructType, TimestampType

from configs.ml_config import EXPECTED_SILVER_SCHEMA, GOLD_PREDICTIONS_SCHEMA
from streaming_inference.predictor import (
    NEW_MESSAGE_INPUT_SCHEMA,
    REQUIRED_INPUT_COLUMNS,
    format_predictions_for_gold,
    predict_from_records,
    predict_messages,
    prepare_new_messages_df,
)


def test_prepare_new_messages_df_rejects_missing_contract_columns(spark):
    """Verify prepare_new_messages_df never invents missing Module 02 contract columns."""
    incomplete_schema = StructType([StructField("text", StringType(), nullable=False)])
    empty_incomplete = spark.createDataFrame([], schema=incomplete_schema)

    with pytest.raises(ValueError, match="missing required contract column"):
        prepare_new_messages_df(empty_incomplete)


def test_prepare_new_messages_df_preserves_source_and_label_types(spark):
    """Verify source, label, and is_labeled names and Spark types match Module 02 contract."""
    empty_contract_df = spark.createDataFrame([], schema=NEW_MESSAGE_INPUT_SCHEMA)
    prepared = prepare_new_messages_df(empty_contract_df, include_subject=True)

    for col in REQUIRED_INPUT_COLUMNS:
        assert col in prepared.columns
    assert prepared.schema["source"].dataType == StringType()
    assert prepared.schema["label"].dataType == StringType()
    assert prepared.schema["is_labeled"].dataType == BooleanType()
    assert "prepared_text" in prepared.columns

    # Verify compatibility when reading directly from Module 02 SILVER_SCHEMA
    empty_silver_df = spark.createDataFrame([], schema=EXPECTED_SILVER_SCHEMA)
    prepared_silver = prepare_new_messages_df(empty_silver_df, include_subject=True)
    assert "prepared_text" in prepared_silver.columns


def test_format_predictions_for_gold_matches_exact_schema_without_fake_rows(spark):
    """Verify probability vector formatting and label/source alignment with GOLD_PREDICTIONS_SCHEMA."""
    scored_schema = StructType(
        [
            StructField("message_id", StringType(), nullable=False),
            StructField("source", StringType(), nullable=False),
            StructField("sender", StringType(), nullable=True),
            StructField("recipient", StringType(), nullable=True),
            StructField("subject", StringType(), nullable=True),
            StructField("text", StringType(), nullable=False),
            StructField("text_length", DoubleType(), nullable=False),
            StructField("label", StringType(), nullable=True),
            StructField("is_labeled", BooleanType(), nullable=False),
            StructField("event_time", TimestampType(), nullable=True),
            StructField("ingestion_time", TimestampType(), nullable=False),
            StructField("prediction", DoubleType(), nullable=False),
            StructField("probability", VectorUDT(), nullable=False),
        ]
    )
    empty_scored = spark.createDataFrame([], schema=scored_schema)

    formatted = format_predictions_for_gold(
        empty_scored,
        model_name="logistic_regression",
        model_version="v1",
    )

    assert [f.name for f in formatted.schema.fields] == [f.name for f in GOLD_PREDICTIONS_SCHEMA.fields]
    assert [f.dataType for f in formatted.schema.fields] == [f.dataType for f in GOLD_PREDICTIONS_SCHEMA.fields]
    assert "label" in formatted.columns
    assert "source" in formatted.columns
    assert "true_label" not in formatted.columns


def test_predict_messages_and_empty_or_invalid_records_contract(spark):
    """Verify predict_messages delegation with mock PipelineModel and strict record validation."""
    empty_records_out = predict_from_records(spark, [], model=MagicMock())
    assert [f.name for f in empty_records_out.schema.fields] == [f.name for f in GOLD_PREDICTIONS_SCHEMA.fields]
    assert empty_records_out.count() == 0

    with pytest.raises(ValueError, match="Record missing required field"):
        predict_from_records(spark, [{"text": "missing id and source"}], model=MagicMock())

    empty_input = spark.createDataFrame([], schema=NEW_MESSAGE_INPUT_SCHEMA)

    def _empty_vec_col():
        from pyspark.ml.linalg import Vectors
        from pyspark.sql import functions as F

        return F.udf(lambda: Vectors.dense([0.5, 0.5]), VectorUDT())()

    def _fake_transform(df):
        return df.withColumn("prediction", df["text_length"].cast(DoubleType())).withColumn(
            "probability",
            _empty_vec_col(),
        )

    mock_model = MagicMock()
    mock_model.transform.side_effect = _fake_transform

    scored = predict_messages(empty_input, model=mock_model, model_name="naive_bayes", model_version="v1")
    mock_model.transform.assert_called_once()
    assert [f.name for f in scored.schema.fields] == [f.name for f in GOLD_PREDICTIONS_SCHEMA.fields]
