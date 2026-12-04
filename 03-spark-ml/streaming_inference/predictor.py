"""Prediction helpers for new messages aligned with Module 02 contract and Gold Hudi sink."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Sequence

from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from batch_training.data_loader import hudi_table_exists
from batch_training.feature_pipeline import prepare_text_column
from configs.ml_config import (
    GOLD_PREDICTIONS_SCHEMA,
    MLConfig,
    VALID_LABELS,
    VALID_SOURCES,
    get_gold_predictions_hudi_options,
)

# Input contract aligned with docs/schemas/message_schema.json and Module 02 Silver
NEW_MESSAGE_INPUT_SCHEMA = StructType(
    [
        StructField("message_id", StringType(), nullable=False),
        StructField("source", StringType(), nullable=False),
        StructField("sender", StringType(), nullable=True),
        StructField("recipient", StringType(), nullable=True),
        StructField("subject", StringType(), nullable=True),
        StructField("text", StringType(), nullable=False),
        StructField("label", StringType(), nullable=True),
        StructField("event_time", TimestampType(), nullable=True),
        StructField("ingestion_time", TimestampType(), nullable=False),
    ]
)

REQUIRED_INPUT_COLUMNS = (
    "message_id",
    "source",
    "sender",
    "recipient",
    "subject",
    "text",
    "label",
    "event_time",
    "ingestion_time",
)


def _empty_to_null(col_expr: F.Column) -> F.Column:
    """Trim string column and convert empty/whitespace-only strings to SQL NULL (matches Module 02)."""
    trimmed = F.trim(col_expr)
    return F.when(trimmed.isNull() | (trimmed == ""), F.lit(None).cast(StringType())).otherwise(trimmed)


def _normalize_text_field(col_expr: F.Column) -> F.Column:
    """Collapse consecutive whitespace and convert empty values to SQL NULL (matches Module 02)."""
    return _empty_to_null(F.regexp_replace(col_expr, r"\s+", " "))


def prepare_new_messages_df(
    df: DataFrame,
    include_subject: bool = True,
) -> DataFrame:
    """Validate required contract columns and normalize source, label, and text identically to Module 02.

    Raises ValueError if required columns from the Module 02 / Kafka contract are missing.
    Filters out records with invalid source or empty message_id/text/ingestion_time.
    """
    missing_cols = [col for col in REQUIRED_INPUT_COLUMNS if col not in df.columns]
    if missing_cols:
        raise ValueError(
            f"Input DataFrame missing required contract column(s): {missing_cols}"
        )

    valid_sources_list = list(VALID_SOURCES)
    valid_labels_list = list(VALID_LABELS)

    raw_label_norm = F.lower(_empty_to_null(F.col("label")))
    clean_label = F.when(
        raw_label_norm.isin(valid_labels_list),
        raw_label_norm,
    ).otherwise(F.lit(None).cast(StringType()))

    normalized = (
        df.withColumn("message_id", _empty_to_null(F.col("message_id")))
        .withColumn("source", F.lower(_empty_to_null(F.col("source"))))
        .withColumn("sender", _empty_to_null(F.col("sender")))
        .withColumn("recipient", _empty_to_null(F.col("recipient")))
        .withColumn("subject", _normalize_text_field(F.col("subject")))
        .withColumn("text", _normalize_text_field(F.col("text")))
        .withColumn("label", clean_label)
        .withColumn("is_labeled", clean_label.isNotNull().cast(BooleanType()))
        .withColumn("event_time", F.col("event_time").cast(TimestampType()))
        .withColumn("ingestion_time", F.col("ingestion_time").cast(TimestampType()))
        .filter(F.col("message_id").isNotNull())
        .filter(F.col("source").isNotNull() & F.col("source").isin(valid_sources_list))
        .filter(F.col("text").isNotNull())
        .filter(F.col("ingestion_time").isNotNull())
        .withColumn("text_length", F.length(F.col("text")).cast(IntegerType()))
    )

    return prepare_text_column(normalized, include_subject=include_subject, output_col="prepared_text")


_probability_to_array = F.udf(
    lambda vec: [float(x) for x in vec.toArray()] if vec is not None else [],
    ArrayType(DoubleType()),
)


def format_predictions_for_gold(
    scored_df: DataFrame,
    model_name: str = "spam_classifier",
    model_version: str = "v1",
) -> DataFrame:
    """Map Spark MLlib prediction & probability columns into GOLD_PREDICTIONS_SCHEMA."""
    probs = _probability_to_array(F.col("probability"))
    ham_prob = probs.getItem(0).cast(DoubleType())
    spam_prob = probs.getItem(1).cast(DoubleType())
    pred_int = F.col("prediction").cast(IntegerType())

    formatted = (
        scored_df.withColumn("_ham_prob", ham_prob)
        .withColumn("_spam_prob", spam_prob)
        .withColumn("_pred_int", pred_int)
        .withColumn("predicted_at", F.current_timestamp())
        .select(
            F.col("message_id").cast(StringType()).alias("message_id"),
            F.col("source").cast(StringType()).alias("source"),
            F.col("sender").cast(StringType()).alias("sender"),
            F.col("recipient").cast(StringType()).alias("recipient"),
            F.col("subject").cast(StringType()).alias("subject"),
            F.col("text").cast(StringType()).alias("text"),
            F.col("text_length").cast(IntegerType()).alias("text_length"),
            F.col("label").cast(StringType()).alias("label"),
            F.col("is_labeled").cast(BooleanType()).alias("is_labeled"),
            F.col("_pred_int").alias("prediction"),
            F.when(F.col("_pred_int") == F.lit(1), F.lit("spam"))
            .otherwise(F.lit("ham"))
            .alias("predicted_label"),
            F.round(F.col("_spam_prob"), 6).alias("spam_probability"),
            F.round(F.col("_ham_prob"), 6).alias("ham_probability"),
            F.round(F.greatest(F.col("_spam_prob"), F.col("_ham_prob")), 6).alias("confidence"),
            F.lit(model_name).alias("model_name"),
            F.lit(model_version).alias("model_version"),
            F.col("event_time").cast(TimestampType()).alias("event_time"),
            F.col("ingestion_time").cast(TimestampType()).alias("ingestion_time"),
            F.col("predicted_at"),
            F.to_date(F.col("predicted_at")).alias("prediction_date"),
        )
    )

    ordered = [
        F.col(field.name).cast(field.dataType).alias(field.name)
        for field in GOLD_PREDICTIONS_SCHEMA.fields
    ]
    return formatted.select(*ordered)


def predict_messages(
    df: DataFrame,
    model: PipelineModel,
    model_name: str = "spam_classifier",
    model_version: str = "v1",
    include_subject: bool = True,
) -> DataFrame:
    """Validate and normalize new messages, score with PipelineModel, and format for Gold Hudi."""
    prepared_df = prepare_new_messages_df(df, include_subject=include_subject)
    scored_df = model.transform(prepared_df)
    return format_predictions_for_gold(
        scored_df,
        model_name=model_name,
        model_version=model_version,
    )


def predict_from_records(
    spark: SparkSession,
    records: Sequence[Dict[str, Any]],
    model: PipelineModel,
    model_name: str = "spam_classifier",
    model_version: str = "v1",
    include_subject: bool = True,
) -> DataFrame:
    """Score a sequence of contract-compliant message dictionaries using a loaded PipelineModel."""
    if not records:
        return spark.createDataFrame([], schema=GOLD_PREDICTIONS_SCHEMA)

    rows = []
    for rec in records:
        missing = [k for k in ("message_id", "source", "text") if not rec.get(k)]
        if missing:
            raise ValueError(f"Record missing required field(s): {missing}")
        rows.append(
            (
                str(rec["message_id"]),
                str(rec["source"]),
                rec.get("sender"),
                rec.get("recipient"),
                rec.get("subject"),
                str(rec["text"]),
                rec.get("label"),
                rec.get("event_time"),
                rec.get("ingestion_time") or datetime.now(timezone.utc),
            )
        )

    input_df = spark.createDataFrame(rows, schema=NEW_MESSAGE_INPUT_SCHEMA)
    return predict_messages(
        input_df,
        model=model,
        model_name=model_name,
        model_version=model_version,
        include_subject=include_subject,
    )


def write_predictions_to_gold_hudi(
    predictions_df: DataFrame,
    config: MLConfig,
    mode: str = "append",
) -> None:
    """Upsert scored predictions into the Gold Hudi table (gold/ml_predictions)."""
    Path(config.gold_predictions_base_path).mkdir(parents=True, exist_ok=True)
    effective_mode = mode if hudi_table_exists(config.gold_predictions_base_path) else "overwrite"
    hudi_opts = get_gold_predictions_hudi_options(config, operation="upsert")
    predictions_df.write.format("hudi").options(**hudi_opts).mode(effective_mode).save(
        config.gold_predictions_base_path
    )
