from datetime import datetime, timedelta
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

from vm_helper import run_layer

# Same retry and email settings as bronze and silver
DEFAULT_ARGS = {
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email": ["logan.umina@usu.edu", "a02357532@usu.edu", "a02404968@usu.edu", "a02342111@usu.edu"],
    "email_on_failure": True,
    "email_on_retry": False,
}

# Step 1: run gold on airflow
def run_gold():
    # pip install -r requirements.txt && cd pipeline && python gold.py
    run_layer("gold")

# Step 2: create the pipeline and add the function as a task
with DAG(
    dag_id="gold",
    # Last layer. Nothing triggers another DAG after this
    schedule=None,
    start_date=datetime(2026, 12, 11),
    catchup=False,
    default_args=DEFAULT_ARGS,
):
    gold = PythonOperator(
        task_id="run_gold",
        python_callable=run_gold,
    )
