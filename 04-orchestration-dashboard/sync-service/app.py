
import json
import sys
from pathlib import Path
from datetime import datetime, timezone

import psycopg2
from psycopg2.extras import execute_values
from fastapi import FastAPI, HTTPException

from pyspark.sql.functions import (
    col,
    count,
    sum as spark_sum,
    when,
    max as spark_max,
)

sys.path.insert(0, "/workspace/02-storage-hudi")
from configs.spark_config import create_spark_session

app = FastAPI(title="Hudi PostgreSQL Sync")

HUDI_PATH = "/opt/data-lake/gold/ml_predictions"
METRICS_PATH = Path("/workspace/03-spark-ml/models/metrics.json")


def get_db_connection():
    return psycopg2.connect(
        host="postgres",
        port=5432,
        dbname="spam_metrics",
        user="airflow",
        password="airflow",
    )


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/sync")
def sync():
    spark = None
    conn = None

    try:
        if not METRICS_PATH.exists():
            raise FileNotFoundError(
                f"Metrics file not found: {METRICS_PATH}"
            )

        spark = create_spark_session(
            "HudiPostgresSync",
            include_kafka=False,
        )

        df = (
            spark.read.format("hudi")
            .load(HUDI_PATH)
            .select(
                "message_id",
                "source",
                "sender",
                "predicted_label",
                "spam_probability",
                "ham_probability",
                "predicted_at",
            )
            .dropDuplicates(["message_id"])
            .filter(
                "message_id IS NOT NULL "
                "AND source IS NOT NULL "
                "AND predicted_label IS NOT NULL "
                "AND predicted_at IS NOT NULL"
            )
        )

        rows = df.collect()

        if not rows:
            raise ValueError("No valid predictions found in Hudi Gold")

        prediction_values = [
            (
                row.message_id,
                row.source,
                row.predicted_label,
                float(row.spam_probability)
                if row.spam_probability is not None else None,
                float(row.ham_probability)
                if row.ham_probability is not None else None,
                row.predicted_at,
                False,
            )
            for row in rows
        ]

        # Aggregate predictions by sender.
        sender_df = (
            df.filter(
                col("sender").isNotNull()
                & (col("sender") != "")
                & (col("sender") != " ")
            )
            .groupBy("sender")
            .agg(
                count("*").alias("total_messages"),
                spark_sum(
                    when(col("predicted_label") == "spam", 1)
                    .otherwise(0)
                ).alias("spam_count"),
                spark_max(
                    when(
                        col("predicted_label") == "spam",
                        col("predicted_at"),
                    )
                ).alias("last_detected_at"),
            )
            .filter(col("spam_count") > 0)
        )

        sender_rows = sender_df.collect()

        sender_values = [
            (
                row.sender,
                int(row.spam_count),
                int(row.total_messages),
                round(
                    100.0 * int(row.spam_count) / int(row.total_messages),
                    2,
                ),
                row.last_detected_at,
            )
            for row in sender_rows
        ]

        with open(METRICS_PATH, "r", encoding="utf-8") as file:
            metrics = json.load(file)

        best_algorithm = metrics["best_algorithm"]
        model_metrics = metrics["models"][best_algorithm]

        evaluated_at = (
            datetime.fromisoformat(metrics["trained_at"])
            .astimezone(timezone.utc)
            .replace(tzinfo=None)
        )

        conn = get_db_connection()

        with conn:
            with conn.cursor() as cursor:

                # Sync predictions.
                execute_values(
                    cursor,
                    """
                    INSERT INTO analytics_predictions (
                        message_id,
                        source,
                        predicted_label,
                        spam_probability,
                        ham_probability,
                        predicted_at,
                        is_demo
                    )
                    VALUES %s
                    ON CONFLICT (message_id) DO UPDATE SET
                        source = EXCLUDED.source,
                        predicted_label = EXCLUDED.predicted_label,
                        spam_probability = EXCLUDED.spam_probability,
                        ham_probability = EXCLUDED.ham_probability,
                        predicted_at = EXCLUDED.predicted_at,
                        is_demo = FALSE
                    """,
                    prediction_values,
                )

                # Sync suspicious senders.
                execute_values(
                    cursor,
                    """
                    INSERT INTO analytics_suspicious_senders (
                        sender,
                        spam_count,
                        total_messages,
                        spam_percentage,
                        last_detected_at,
                        updated_at
                    )
                    VALUES %s
                    ON CONFLICT (sender) DO UPDATE SET
                        spam_count = EXCLUDED.spam_count,
                        total_messages = EXCLUDED.total_messages,
                        spam_percentage = EXCLUDED.spam_percentage,
                        last_detected_at = EXCLUDED.last_detected_at,
                        updated_at = CURRENT_TIMESTAMP
                    """,
                    [
                        values + (datetime.now(),)
                        for values in sender_values
                    ],
                )

                # Sync model metrics without inserting duplicates.
                cursor.execute(
                    """
                    INSERT INTO analytics_model_metrics (
                        model_name,
                        model_version,
                        precision_score,
                        recall_score,
                        f1_score,
                        evaluated_at,
                        is_demo
                    )
                    SELECT %s, %s, %s, %s, %s, %s, FALSE
                    WHERE NOT EXISTS (
                        SELECT 1
                        FROM analytics_model_metrics
                        WHERE model_name = %s
                          AND model_version IS NOT DISTINCT FROM %s
                          AND evaluated_at = %s
                          AND is_demo = FALSE
                    )
                    """,
                    (
                        best_algorithm,
                        None,
                        model_metrics["precision"],
                        model_metrics["recall"],
                        model_metrics["f1_score"],
                        evaluated_at,
                        best_algorithm,
                        None,
                        evaluated_at,
                    ),
                )

                metrics_inserted = cursor.rowcount

        return {
            "status": "success",
            "predictions_synced": len(prediction_values),
            "suspicious_senders_synced": len(sender_values),
            "model_metrics_inserted": metrics_inserted,
            "model_name": best_algorithm,
            "database": "spam_metrics",
        }

    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))

    finally:
        if conn is not None:
            conn.close()

        if spark is not None:
            spark.stop()
