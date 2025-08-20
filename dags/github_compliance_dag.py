from __future__ import annotations
import os
import sys
from datetime import timedelta
import pendulum

from airflow import DAG
from airflow.operators.python import PythonOperator

# לאפשר יבוא קוד מהתיקיה /opt/airflow/src בתוך הקונטיינר
sys.path.append("/opt/airflow/src")  # noqa: E402

# יבואי ה-ETL (לא יחסיים)
from extract import run_extract            # noqa: E402
from transform import transform_all        # noqa: E402
from load import finalize_output           # noqa: E402

OWNER = os.getenv("GITHUB_OWNER", "Scytale-exercise")

# אזור זמן (Airflow יקבע את ה-cron לפי ה-timezone של start_date)
LOCAL_TZ = pendulum.timezone("Asia/Jerusalem")
# start_date בעבר, סטטי, כדי למנוע backfill (catchup=False)
START = pendulum.datetime(2025, 8, 1, 0, 0, 0, tz=LOCAL_TZ) - pendulum.duration(days=1)

with DAG(
    dag_id="github_pr_compliance",
    description="Daily ETL: GitHub PR compliance (extract -> transform -> load)",
    # לפי הדרישה: 12:00 AM (חצות)
    schedule_interval="0 0 * * *",
    start_date=START,
    catchup=False,
    default_args={
        "owner": "data-eng",
        "retries": 2,
        "retry_delay": timedelta(minutes=3),
    },
    tags=["github", "etl", "compliance"],
) as dag:

    extract = PythonOperator(
        task_id="extract",
        python_callable=run_extract,
    )

    def _transform(owner: str) -> str:
        return transform_all(owner)

    transform = PythonOperator(
        task_id="transform",
        python_callable=_transform,
        op_kwargs={"owner": OWNER},
    )

    def _load(parquet_path: str) -> str:
        return finalize_output(parquet_path)

    load = PythonOperator(
        task_id="load",
        python_callable=_load,
        op_kwargs={"parquet_path": "{{ ti.xcom_pull(task_ids='transform') }}"},
    )

    extract >> transform >> load
