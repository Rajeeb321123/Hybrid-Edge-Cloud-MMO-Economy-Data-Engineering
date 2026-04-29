from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

default_args = {
    'owner': 'data_engineer',
    'start_date': datetime(2026, 1, 1),
}

with DAG(
    dag_id='mmo_manual_environment_reset',
    default_args=default_args,
    description='Manually wipes all ADLS and Cosmos DB data',
    schedule_interval=None, # None means it NEVER runs automatically!
    catchup=False,
    tags=['mmo_maintenance'],
) as dag:

    # Notice we append the --force flag here to bypass the input prompt
    run_cleanup = BashOperator(
        task_id='execute_azure_wipe',
        bash_command='python /opt/airflow/project/clean_azure_environment.py --force'
    )