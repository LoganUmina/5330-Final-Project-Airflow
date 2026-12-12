from datetime import datetime, timedelta
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

from vm_helper import run_layer

# Same retry and email settings as bronze
DEFAULT_ARGS = {
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email": ["logan.umina@usu.edu", "a02357532@usu.edu", "a02404968@usu.edu", "a02342111@usu.edu"],
    "email_on_failure": True,
    "email_on_retry": False,
}

# Step 1: Run silver in airflow
def run_silver():
    # pip install -r requirements.txt && cd pipeline && python silver.py
    run_layer("silver")

# Step 2: create the pipeline and add the function as a task
with DAG(
    dag_id="silver",
    # No clock. Bronze triggers this DAG. schedule=None is copied from first_dag.py
    schedule=None,
    start_date=datetime(2026, 12, 11),
    catchup=False,
    default_args=DEFAULT_ARGS,
):
    silver = PythonOperator(
        task_id="run_silver",
        python_callable=run_silver,
    )
    # trigger the next layer's DAG
    trigger_gold = TriggerDagRunOperator(
        task_id="trigger_gold",
        trigger_dag_id="gold",
        wait_for_completion=False,
    )
    silver >> trigger_gold