"""Kafka Structured Streaming -> Spark ML -> Hudi Gold."""

from __future__ import annotations

import logging

from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, from_json

from configs.ml_config import get_ml_config
from configs.spark_config import create_spark_session
from streaming_inference.predictor import (
    NEW_MESSAGE_INPUT_SCHEMA,
    predict_messages,
    write_predictions_to_gold_hudi,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)


def process_batch(batch_df: DataFrame, batch_id: int, model, config) -> None:
    if batch_df.limit(1).count() == 0:
        logger.info("Batch %s is empty. Skipping.", batch_id)
        return

    logger.info("Processing batch %s", batch_id)

    predictions_df = predict_messages(batch_df, model=model)

    write_predictions_to_gold_hudi(
        predictions_df,
        config=config,
        mode="append",
    )

    logger.info("Batch %s successfully written to Hudi Gold.", batch_id)


def main() -> None:
    config = get_ml_config()

    spark = create_spark_session(
        app_name="IL15-Kafka-ML-Streaming",
        include_kafka=True,
    )

    logger.info("Loading trained model from %s", config.model_path)
    model = PipelineModel.load(config.model_path)

    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", config.kafka_bootstrap_servers)
        .option("subscribe", config.kafka_topic_messages)
        .option("startingOffsets", "earliest")
        .load()
    )

    messages_df = (
        kafka_df
        .select(
            from_json(
                col("value").cast("string"),
                NEW_MESSAGE_INPUT_SCHEMA,
            ).alias("message")
        )
        .select("message.*")
        .filter(
            col("message_id").isNotNull()
            & col("source").isNotNull()
            & col("text").isNotNull()
        )
    )

    def process_micro_batch(batch_df: DataFrame, batch_id: int) -> None:
        process_batch(batch_df, batch_id, model, config)

    query = (
        messages_df.writeStream
        .queryName("il15_spam_detection_stream")
        .outputMode("append")
        .foreachBatch(process_micro_batch)
        .option("checkpointLocation", config.checkpoint_dir)
        .trigger(processingTime="10 seconds")
        .start()
    )

    logger.info("Kafka ML Streaming started.")

    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        logger.info("Stopping Kafka ML Streaming...")
        query.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
