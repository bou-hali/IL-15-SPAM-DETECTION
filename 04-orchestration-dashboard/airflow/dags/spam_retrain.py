
from datetime import datetime, timedelta
from pathlib import Path
import subprocess
import socket
import requests

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator


# Shared Data Lake paths
DATA_LAKE = "/opt/data-lake"
HUDI_DATA_LAKE = "/workspace/02-storage-hudi/data-lake"

# Kafka configuration
KAFKA_HOST = "kafka"
KAFKA_PORT = 29092

# Hudi Sync API
SYNC_API = "http://hudi-sync:8000"


default_args = {
    "owner": "spam-detection",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}


def run_docker_command(command):
    """Execute a command inside an existing project container."""
    result = subprocess.run(
        ["docker", "exec"] + command,
        capture_output=True,
        text=True,
        timeout=3600,
    )

    print(result.stdout)

    if result.stderr:
        print(result.stderr)

    result.check_returncode()


def check_kafka():
    """Verify Kafka broker availability."""
    with socket.create_connection(
        (KAFKA_HOST, KAFKA_PORT),
        timeout=10,
    ):
        print("Kafka broker is reachable.")


def ingest_once():
    """
    Run producer only when explicitly enabled.
    Prevent duplicate ingestion by default.
    """
    completed = Variable.get(
        "spam_ingestion_completed",
        default_var="true",
    ).lower()

    if completed == "true":
        print(
            "Ingestion skipped: existing messages "
            "are already ingested."
        )
        return

    run_docker_command([
        "il15_ingestion",
        "python",
        "/workspace/01-ingestion-kafka/producers/producer.py",
    ])

    Variable.set("spam_ingestion_completed", "true")

    print("Ingestion completed successfully.")


def kafka_to_bronze():
    """Ingest available Kafka messages into Bronze Hudi."""
    run_docker_command([
        "il15_storage_hudi_spark",
        "python",
        "-m",
        "scripts.kafka_to_bronze",
        "--data-lake-root",
        HUDI_DATA_LAKE,
        "--available-now",
    ])


def bronze_to_silver():
    """Transform Bronze Hudi data into Silver."""
    run_docker_command([
        "il15_storage_hudi_spark",
        "python",
        "-m",
        "scripts.bronze_to_silver",
        "--data-lake-root",
        HUDI_DATA_LAKE,
    ])


def silver_to_gold():
    """Aggregate Silver data into Gold statistics."""
    run_docker_command([
        "il15_storage_hudi_spark",
        "python",
        "-m",
        "scripts.silver_to_gold",
        "--data-lake-root",
        HUDI_DATA_LAKE,
    ])


def train_model():
    """Train and evaluate Spark ML classifiers."""
    run_docker_command([
        "il15_spark_ml",
        "python",
        "-m",
        "batch_training.train_evaluate",
        "--data-lake-root",
        DATA_LAKE,
        "--train-ratio",
        "0.8",
        "--seed",
        "42",
    ])


def check_hudi_gold():
    """Validate Gold ML predictions Hudi table."""
    path = Path(DATA_LAKE) / "gold" / "ml_predictions"

    if not path.exists():
        raise FileNotFoundError(
            f"Hudi predictions path missing: {path}"
        )

    if not (path / ".hoodie").exists():
        raise RuntimeError(
            "Hudi metadata directory is missing."
        )

    partitions = list(path.glob("source=*"))

    if not partitions:
        raise RuntimeError(
            "No Hudi source partitions found."
        )

    print(
        f"Hudi Gold predictions available: "
        f"{len(partitions)} partitions."
    )


def check_sync_service():
    """Check Hudi Sync API health."""
    response = requests.get(
        f"{SYNC_API}/health",
        timeout=15,
    )

    response.raise_for_status()

    result = response.json()

    if result.get("status") != "ok":
        raise RuntimeError(
            f"Sync service unhealthy: {result}"
        )

    print("Hudi Sync API is healthy.")


def sync_to_postgres():
    """Synchronize Hudi predictions and metrics to PostgreSQL."""
    response = requests.post(
        f"{SYNC_API}/sync",
        json={},
        timeout=300,
    )

    response.raise_for_status()

    result = response.json()

    if result.get("status") != "success":
        raise RuntimeError(
            f"Synchronization failed: {result}"
        )

    print(
        f"PostgreSQL synchronization result: {result}"
    )

    return result


# =====================================================
# MASTER AIRFLOW DAG
# =====================================================

with DAG(
    dag_id="spam_detection_pipeline",
    description=(
        "Master DAG: Kafka, Hudi, Spark ML "
        "and PostgreSQL"
    ),
    start_date=datetime(2026, 12, 12),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["spam-detection", "master-pipeline"],
) as dag:

    # 1. Kafka availability
    kafka_check = PythonOperator(
        task_id="check_kafka_broker",
        python_callable=check_kafka,
    )

    # 2. One-time ingestion
    ingestion = PythonOperator(
        task_id="ingestion_once_without_duplicates",
        python_callable=ingest_once,
    )

    # 3. Kafka -> Bronze
    kafka_bronze = PythonOperator(
        task_id="ingest_kafka_to_bronze",
        python_callable=kafka_to_bronze,
    )

    # 4. Bronze -> Silver
    bronze_silver = PythonOperator(
        task_id="transform_bronze_to_silver",
        python_callable=bronze_to_silver,
    )

    # 5. Silver -> Gold
    silver_gold = PythonOperator(
        task_id="aggregate_silver_to_gold",
        python_callable=silver_to_gold,
    )

    # 6. Spark ML training and evaluation
    ml_training = PythonOperator(
        task_id="train_and_evaluate_ml_model",
        python_callable=train_model,
    )

    # 7. Validate Hudi predictions
    hudi_check = PythonOperator(
        task_id="validate_hudi_gold_predictions",
        python_callable=check_hudi_gold,
    )

    # 8. Check synchronization service
    sync_health = PythonOperator(
        task_id="check_hudi_sync_service",
        python_callable=check_sync_service,
    )

    # 9. PostgreSQL synchronization
    postgres_sync = PythonOperator(
        task_id="sync_predictions_and_metrics_to_postgres",
        python_callable=sync_to_postgres,
    )

    # Pipeline execution order
    (
        kafka_check
        >> ingestion
        >> kafka_bronze
        >> bronze_silver
        >> silver_gold
        >> ml_training
        >> hudi_check
        >> sync_health
        >> postgres_sync
    )
