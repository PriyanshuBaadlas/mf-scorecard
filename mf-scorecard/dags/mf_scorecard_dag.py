"""Mutual fund scorecard: AMFI + mfapi.in -> PostgreSQL -> Metabase.

refresh_universe >> backfill_history >> check_quality >> compute_scorecard

Runs at 06:00 IST, Tuesday to Saturday (00:30 UTC), after AMFI has published
the previous trading day's NAVs. The task code lives in dags/mfscore/.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from mfscore import pipeline

CONN_ID = "mf_postgres"


def _engine():
    return PostgresHook(postgres_conn_id=CONN_ID).get_sqlalchemy_engine()


def refresh_universe():
    return pipeline.refresh_universe(_engine())


def backfill_history():
    return pipeline.backfill_history(_engine())


def check_quality():
    pipeline.check_quality(_engine())


def compute_scorecard():
    return pipeline.compute_scorecard(_engine())


with DAG(
    dag_id="mf_scorecard",
    description="Daily risk-adjusted scorecard of Indian equity mutual funds vs their category and index",
    start_date=datetime(2026, 1, 1),
    schedule="30 0 * * 2-6",
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=2),
    default_args={
        "owner": "mf-scorecard",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["mutual-funds", "finance"],
) as dag:

    t1 = PythonOperator(
        task_id="refresh_universe",
        python_callable=refresh_universe,
        retries=3,                          # AMFI's site is sometimes slow in the morning
        retry_delay=timedelta(minutes=10),
        execution_timeout=timedelta(minutes=10),
    )
    t2 = PythonOperator(
        task_id="backfill_history",
        python_callable=backfill_history,
        retries=2,
        execution_timeout=timedelta(minutes=60),  # first run loads ~230 funds
    )
    t3 = PythonOperator(
        task_id="check_quality",
        python_callable=check_quality,
        retries=0,                          # a failed check is a signal, not a glitch
        execution_timeout=timedelta(minutes=5),
    )
    t4 = PythonOperator(
        task_id="compute_scorecard",
        python_callable=compute_scorecard,
        execution_timeout=timedelta(minutes=20),
    )

    t1 >> t2 >> t3 >> t4
