from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator

# --- Fonctions Python (fictives pour l'instant) ---

def evaluate_model():
    """Simule l'évaluation: on retourne des métriques fictives."""
    metrics = {"precision": 0.95, "recall": 0.90, "f1": 0.92}
    print(f"Métriques du modèle candidat: {metrics}")
    return metrics  # kaytsjjel f XCom

def get_prod_f1():
    """Simule le F1 du modèle en production."""
    return 0.90

def choose_branch(ti):
    """Compare le F1 du candidat et celui de la prod."""
    new_metrics = ti.xcom_pull(task_ids="evaluate")
    new_f1 = new_metrics["f1"]
    old_f1 = get_prod_f1()
    print(f"F1 candidat = {new_f1} | F1 prod = {old_f1}")
    if new_f1 >= old_f1:
        return "promote"
    return "skip"

def write_metrics(ti):
    metrics = ti.xcom_pull(task_ids="evaluate")
    print(f"Écriture des métriques: {metrics}")

# --- Le DAG ---

with DAG(
    dag_id="spam_retrain",
    description="Réentraînement et évaluation du modèle anti-spam",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["spam", "ml"],
) as dag:

    quality_check = BashOperator(
        task_id="quality_check",
        bash_command='echo "Contrôle qualité des données Silver..."',
    )

    train = BashOperator(
        task_id="train",
        bash_command='echo "Entraînement du modèle candidat..."',
    )

    evaluate = PythonOperator(
        task_id="evaluate",
        python_callable=evaluate_model,
    )

    compare = BranchPythonOperator(
        task_id="compare",
        python_callable=choose_branch,
    )

    promote = BashOperator(
        task_id="promote",
        bash_command='echo "Promotion: le candidat devient le modèle de production"',
    )

    skip = EmptyOperator(task_id="skip")

    save_metrics = PythonOperator(
        task_id="write_metrics",
        python_callable=write_metrics,
        trigger_rule="none_failed_min_one_success",
    )

    quality_check >> train >> evaluate >> compare >> [promote, skip] >> save_metrics