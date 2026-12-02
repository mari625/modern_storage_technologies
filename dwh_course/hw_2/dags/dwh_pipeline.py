"""
DAG: grocery_elt
- load_raw: загрузка CSV из data/raw/ в схему raw
- dbt_run: материализация staging и marts
- dbt_test: проверки качества данных
- publish: фиксация успешной публикации
"""
import sys
from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models.param import Param

sys.path.insert(0, str(Path(__file__).parent))
from demo import (
    START, END, validate_interval,
    load_raw, run_dbt, publish, status,
)


def task_load(**context):
    interval = (
        context["params"]["interval_start"],
        context["params"]["interval_end"],
    )
    validate_interval(*interval)
    load_raw()
    return interval


def task_dbt_run(**context):
    start = context["params"]["interval_start"]
    end = context["params"]["interval_end"]
    run_dbt("run", start, end)


def task_dbt_test(**context):
    start = context["params"]["interval_start"]
    end = context["params"]["interval_end"]
    run_dbt("test", start, end)


def task_publish(**context):
    start = context["params"]["interval_start"]
    end = context["params"]["interval_end"]
    return publish(start, end)



with DAG(
    dag_id="grocery_elt",
    description="Grocery Sales ELT: raw → staging → marts",
    start_date=datetime(2018, 3, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={
        "interval_start": Param(
            START, type="string", format="date",
            title="First included day",
            description="Срез: начало интервала (включительно)",
        ),
        "interval_end": Param(
            END, type="string", format="date",
            title="First excluded day",
            description="Срез: конец интервала (исключительно)",
        ),
    },
    tags={"hse", "dbt", "grocery"},
) as dag:

    load_raw_task = PythonOperator(
        task_id="load_raw",
        python_callable=task_load,
    )

    dbt_run_task = PythonOperator(
        task_id="dbt_run",
        python_callable=task_dbt_run,
    )

    dbt_test_task = PythonOperator(
        task_id="dbt_test",
        python_callable=task_dbt_test,
    )

    publish_task = PythonOperator(
        task_id="publish",
        python_callable=task_publish,
    )

    load_raw_task >> dbt_run_task >> dbt_test_task >> publish_task