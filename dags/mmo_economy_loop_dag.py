from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='mmo_market_optimizer_loop',
    default_args=default_args,
    description='Executes the PySpark Market Optimizer every 5 minutes',
    schedule_interval='*/5 * * * *', # Cron syntax for "Every 5 Minutes"
    catchup=False,
    tags=['mmo_economy'],
) as dag:

    run_spark_job = BashOperator(
        task_id='run_pyspark_optimizer',
        bash_command='python /opt/airflow/project/market_optimizer_job.py'
    )