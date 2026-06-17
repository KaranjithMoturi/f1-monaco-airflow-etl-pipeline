from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

def test_task():
    print("DAG loaded successfully")

with DAG(
    dag_id="test_f1_dag",
    start_date=datetime(2026, 4, 22),
    schedule=None,
    catchup=False
) as dag:

    run_test = PythonOperator(
        task_id="run_test",
        python_callable=test_task
    )