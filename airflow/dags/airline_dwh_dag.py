from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup

SPARK_CMD = (
    "docker compose -p airline-data-pipeline -f /opt/project/docker-compose.yml run --rm spark "
    "--master local[*] "
    "--jars /opt/spark-extra-jars/postgresql-42.7.14.jar "
    "/opt/spark-apps/ingest_to_stg.py"
)

PG_CONN = "postgresql://postgres:postgres@host.docker.internal:5432/demo"

with DAG(
    dag_id="airline_dwh_daily_pipeline",
    start_date=datetime(2025, 10, 1),
    end_date=datetime(2025, 10, 10),  # Для теста прогоним первые 10 дней октября!
    schedule="@daily",
    catchup=True,                     # Включаем Backfill (автопрогон за прошлые даты)
    max_active_runs=1,                # Выполняем дни строго по очереди, чтобы не положить ноутбук
    tags=["dwh", "spark"],
) as dag:

    with TaskGroup(group_id="extract_to_stg") as extract_group:
        incremental_tables = ["flights", "bookings", "tickets", "segments", "boarding_passes"]

        for table in incremental_tables:
            BashOperator(
                task_id=f"ingest_{table}",
                bash_command=f"{SPARK_CMD} --table {table} --load_date {{{{ ds }}}}",
            )

    transform_dds = BashOperator(
        task_id="load_dds_layer",
        bash_command=f"psql {PG_CONN} -v ON_ERROR_STOP=1 -f /opt/airflow/sql/load_dds.sql",
    )

    build_dm = BashOperator(
        task_id="build_dm_marts",
        bash_command=f"psql {PG_CONN} -v ON_ERROR_STOP=1 -f /opt/airflow/sql/build_dm.sql",
    )

    extract_group >> transform_dds >> build_dm