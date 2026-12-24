"""Daily football pipeline.

extract (StatsBomb + football-data.org) -> Spark Silver -> Spark Gold
-> data quality checks -> load Gold into PostgreSQL

Each step is the same script we ran by hand, so the DAG only adds scheduling,
ordering, retries and monitoring.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT = "/opt/airflow/project"

default_args = {
    "owner": "omar",
    "retries": 2,                         # retry temporary failures (network, API)
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="football_pipeline",
    description="Bronze -> Silver -> Gold -> quality checks -> Postgres",
    start_date=datetime(2026, 1, 1),
    schedule="0 6 * * *",                 # every day at 06:00 UTC
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["football", "data-engineering"],
) as dag:

    extract_statsbomb = BashOperator(
        task_id="extract_statsbomb",
        bash_command=f"cd {PROJECT}/extractor && python statsbomb.py",
    )

    extract_footballdata = BashOperator(
        task_id="extract_footballdata",
        bash_command=f"cd {PROJECT}/extractor && python footballdata.py",
    )

    spark_silver = BashOperator(
        task_id="spark_silver",
        bash_command=f"cd {PROJECT}/spark && python silver.py",
    )

    spark_gold = BashOperator(
        task_id="spark_gold",
        bash_command=f"cd {PROJECT}/spark && python gold.py",
    )

    quality_checks = BashOperator(
        task_id="quality_checks",             # exits with code 1 on errors -> stops the DAG
        bash_command=f"cd {PROJECT}/spark && python quality_checks.py",
    )

    load_to_postgres = BashOperator(
        task_id="load_to_postgres",
        bash_command=f"cd {PROJECT}/warehouse && python load_gold.py",
    )

    [extract_statsbomb, extract_footballdata] >> spark_silver >> spark_gold >> quality_checks >> load_to_postgres
