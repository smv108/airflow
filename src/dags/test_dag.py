from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
default_args={
    'retry' : 5,
    'retry_delay' : timedelta(minutes = 5)
}
def _print_it(**kwargs):
    print("yes I am working")
    print(kwargs)
    
with DAG(dag_id='test_dag', start_date=datetime(2024,7,10), schedule=None, default_args=default_args) as dag:
    dummy_task = DummyOperator(
        task_id = 'dummy'
    )

    print_task = PythonOperator(
        task_id = "python_task",
        python_callable = _print_it
    )

print_task >> dummy_task
