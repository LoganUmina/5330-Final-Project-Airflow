from datetime import datetime, timedelta
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

from vm_helper import run_layer

# Failed layers exit with a non-zero code, so airflow retries it, sending a failure email after retries are used up.
DEFAULT_ARGS = {
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email": ["logan.umina@usu.edu", "a02357532@usu.edu", "a02404968@usu.edu", "a02342111@usu.edu"],
    "email_on_failure": True,
    "email_on_retry": False,
}

# Step 1: Run the bronze layer in airflow
def run_bronze():
    run_layer("bronze")

# Step 2: create the pipeline and add the function as a task
with DAG(
    dag_id="bronze",
    schedule="0 */2 * * *",
    start_date=datetime(2026, 12, 11),
    catchup=False,
    default_args=DEFAULT_ARGS,
):
    bronze = PythonOperator(
        task_id="run_bronze",
        python_callable=run_bronze,
    )
    # Each DAG triggers the next layer's DAG. Silver and Gold has no schedule of its own.
    trigger_silver = TriggerDagRunOperator(
        task_id="trigger_silver",
        trigger_dag_id="silver",
        wait_for_completion=False,
    )
    bronze >> trigger_silver
