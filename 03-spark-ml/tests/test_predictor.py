"""Unit and isolated end-to-end tests for predictor, ISO 8601 timestamps, NULLs, and Gold contract."""

from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest
from pyspark.ml.linalg import VectorUDT
from pyspark.sql.types import BooleanType, DoubleType, StringType, StructField, StructType, TimestampType

from batch_training.feature_pipeline import build_ml_pipeline
from batch_training.train_evaluate import load_model, save_model
from configs.ml_config import EXPECTED_SILVER_SCHEMA, GOLD_PREDICTIONS_SCHEMA, get_ml_config
from streaming_inference.predictor import (
    NEW_MESSAGE_INPUT_SCHEMA,
    REQUIRED_INPUT_COLUMNS,
    format_predictions_for_gold,
    predict_from_records,
    predict_messages,
    prepare_new_messages_df,
    write_predictions_to_gold_hudi,
)


def _fit_isolated_test_model(spark):
    """Fit a small PipelineModel exclusively in memory for isolated unit tests."""
    train_rows = [
        ("win free cash prize urgent", 1.0),
        ("free prize winner urgent call", 1.0),
        ("claim urgent free cash prize", 1.0),
        ("meeting schedule tomorrow office", 0.0),
        ("attached project schedule review", 0.0),
        ("lunch meeting office tomorrow", 0.0),
    ]
    train_df = spark.createDataFrame(train_rows, schema=["prepared_text", "label_index"])
    return build_ml_pipeline(algorithm="logistic_regression", min_df=1.0, vocab_size=200).fit(train_df)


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

    empty_silver_df = spark.createDataFrame([], schema=EXPECTED_SILVER_SCHEMA)
    prepared_silver = prepare_new_messages_df(empty_silver_df, include_subject=True)
    assert "prepared_text" in prepared_silver.columns


def test_format_predictions_for_gold_matches_exact_schema_without_fake_rows(spark):
    """Verify JVM vector_to_array formatting and label/source alignment with GOLD_PREDICTIONS_SCHEMA."""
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


def test_predict_from_records_iso8601_nulls_and_reload_consistency(spark, tmp_path):
    """Verify ISO 8601 timestamps, NULL fields, invalid dates, reload consistency, and Gold Hudi write."""
    model = _fit_isolated_test_model(spark)
    model_dir = str(tmp_path / "models" / "test_pipeline")
    save_model(model, model_dir)
    reloaded_model = load_model(model_dir)

    records = [
        {
            "message_id": "rec-sms-1",
            "source": "SMS_SPAM_COLLECTION",
            "sender": None,
            "recipient": None,
            "subject": None,
            "text": "Win free cash prize urgent",
            "label": "SPAM",
            "event_time": None,
            "ingestion_time": "2026-12-01T10:00:00Z",
        },
        {
            "message_id": "rec-enron-1",
            "source": "enron_email_dataset",
            "sender": "allen@enron.com",
            "recipient": "rangel@enron.com",
            "subject": "Project Schedule",
            "text": "Meeting schedule review tomorrow office",
            "label": None,
            "event_time": "2001-10-16T14:32:00+00:00",
            "ingestion_time": datetime(2026, 12, 1, 10, 5, tzinfo=timezone.utc),
        },
        {
            "message_id": "rec-bad-event-time",
            "source": "enron_email_dataset",
            "sender": "bob@enron.com",
            "recipient": None,
            "subject": "Update",
            "text": "Attached project schedule review",
            "label": "unknown_label",
            "event_time": "not-a-valid-date",
            "ingestion_time": "2026-12-01T10:10:00Z",
        },
    ]

    preds_before = predict_from_records(
        spark, records, model=model, model_name="logistic_regression", model_version="v1"
    )
    preds_after = predict_from_records(
        spark, records, model=reloaded_model, model_name="logistic_regression", model_version="v1"
    )

    rows_before = {r["message_id"]: r for r in preds_before.collect()}
    rows_after = {r["message_id"]: r for r in preds_after.collect()}

    assert set(rows_before.keys()) == {"rec-sms-1", "rec-enron-1", "rec-bad-event-time"}
    for msg_id in rows_before:
        assert rows_before[msg_id]["prediction"] == rows_after[msg_id]["prediction"]
        assert rows_before[msg_id]["spam_probability"] == rows_after[msg_id]["spam_probability"]
        assert rows_before[msg_id]["ham_probability"] == rows_after[msg_id]["ham_probability"]

    sms_row = rows_before["rec-sms-1"]
    assert sms_row["source"] == "sms_spam_collection"
    assert sms_row["label"] == "spam"
    assert sms_row["is_labeled"] is True
    assert sms_row["event_time"] is None
    assert sms_row["predicted_label"] == "spam"
    assert abs((sms_row["spam_probability"] + sms_row["ham_probability"]) - 1.0) < 1e-5

    enron_row = rows_before["rec-enron-1"]
    assert enron_row["label"] is None
    assert enron_row["is_labeled"] is False
    assert enron_row["event_time"] is not None
    assert enron_row["predicted_label"] == "ham"

    bad_ev_row = rows_before["rec-bad-event-time"]
    assert bad_ev_row["event_time"] is None
    assert bad_ev_row["label"] is None
    assert bad_ev_row["is_labeled"] is False

    # Write predictions to isolated Hudi gold/ml_predictions and read back
    cfg = get_ml_config(str(tmp_path))
    write_predictions_to_gold_hudi(preds_after, cfg)
    hudi_rows = spark.read.format("hudi").load(cfg.gold_predictions_base_path).collect()
    assert len(hudi_rows) == 3

    # Invalid required ingestion_time must raise ValueError explicitly
    with pytest.raises(ValueError, match="Invalid ISO 8601 timestamp for 'ingestion_time'"):
        predict_from_records(
            spark,
            [
                {
                    "message_id": "bad-ing",
                    "source": "sms_spam_collection",
                    "text": "hello",
                    "ingestion_time": "not-a-timestamp",
                }
            ],
            model=model,
        )


def test_predict_from_records_rejects_null_ingestion_time(spark):
    """Verify required ingestion_time cannot be None."""
    model = _fit_isolated_test_model(spark)

    record = {
        "message_id": "missing-ingestion",
        "source": "sms_spam_collection",
        "text": "Hello, this is a test message",
        "ingestion_time": None,
    }

    with pytest.raises(
        ValueError,
        match="Missing required timestamp for field 'ingestion_time'",
    ):
        predict_from_records(spark, [record], model=model)

def test_predict_messages_parses_string_iso_timestamps_from_dataframe(spark):
    """Verify predict_messages handles Kafka-style StringType ISO 8601 timestamp columns."""
    model = _fit_isolated_test_model(spark)
    string_ts_schema = StructType(
        [
            StructField("message_id", StringType(), nullable=False),
            StructField("source", StringType(), nullable=False),
            StructField("sender", StringType(), nullable=True),
            StructField("recipient", StringType(), nullable=True),
            StructField("subject", StringType(), nullable=True),
            StructField("text", StringType(), nullable=False),
            StructField("label", StringType(), nullable=True),
            StructField("event_time", StringType(), nullable=True),
            StructField("ingestion_time", StringType(), nullable=False),
        ]
    )
    df = spark.createDataFrame(
        [
            (
                "str-ts-1",
                "enron_email_dataset",
                "a@enron.com",
                "b@enron.com",
                "Meeting",
                "Meeting schedule tomorrow office",
                None,
                "2001-10-16T14:32:00Z",
                "2026-12-01T10:00:00Z",
            ),
            (
                "str-ts-bad-ing",
                "sms_spam_collection",
                None,
                None,
                None,
                "Win free cash prize",
                "spam",
                None,
                "invalid-ingestion",
            ),
        ],
        schema=string_ts_schema,
    )

    scored = predict_messages(df, model=model).collect()
    assert len(scored) == 1
    assert scored[0]["message_id"] == "str-ts-1"
    assert scored[0]["event_time"] is not None
    assert scored[0]["ingestion_time"] is not None


def test_empty_records_guard(spark):
    """Verify predict_from_records returns empty GOLD_PREDICTIONS_SCHEMA DataFrame on empty list."""
    empty_records_out = predict_from_records(spark, [], model=MagicMock())
    assert [f.name for f in empty_records_out.schema.fields] == [f.name for f in GOLD_PREDICTIONS_SCHEMA.fields]
    assert empty_records_out.count() == 0

    with pytest.raises(ValueError, match="Record missing required field"):
        predict_from_records(spark, [{"text": "missing id and source"}], model=MagicMock())
