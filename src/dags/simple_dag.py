from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.operators.bash import BashOperator
from airflow.models.baseoperator import chain, cross_downstream
from datetime import datetime, timedelta

default_args = {
    'retry' : 5,
    'retry_delay' : timedelta(minutes=5)
}

def _downloading_date(ti):
    with open('/tmp/my_file.txt', 'w') as f:
        f.write("My data")
    ti.xcom_push(key='my_key', value=33)

def _checking_data(ti):
    my_xcom=ti.xcom_pull(key="my_key", task_ids=['downloading_date'])
    print("yeah")
    print(my_xcom)

def _failure(context):
    print("on failure call back")
    print(contexts)

with DAG(dag_id='sample_dag', start_date=datetime(2024,7,19), schedule_interval=None, default_args=default_args) as dag:
    
    downloading_date = PythonOperator(
        task_id="downloading_date",
        python_callable=_downloading_date,
        op_kwargs={'my_param' : 42}
    )

    checking_data = PythonOperator(
        task_id ="checking_data",
        python_callable=_checking_data
    )
    waiting_for_data = FileSensor(
        task_id = 'waiting_for_data',
        fs_conn_id = 'fs_default',
        filepath = 'my_file.txt'
    )

    processing_date = BashOperator(
        task_id='processing_date',
        bash_command = ' exit 1',
        on_failure_callback = _failure
    )

downloading_date >> checking_data >> waiting_for_data >> processing_date