from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

# Spark streaming runs continuously; Airflow only schedules the dbt layer.
with DAG("dbt_txn", start_date=datetime(2026, 1, 1), schedule="*/5 * * * *", catchup=False, max_active_runs=1):
    # target/log paths stay inside the container: the mounted ./dbt may hold a host
    # partial_parse.msgpack whose macro paths don't exist here (KeyError on parse).
    BashOperator(
        task_id="dbt_build",
        bash_command="cd /opt/airflow/dbt && dbt build --profiles-dir . "
        "--target-path /tmp/dbt-target --log-path /tmp/dbt-logs",
    )
