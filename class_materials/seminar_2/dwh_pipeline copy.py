import sys
from pathlib import Path
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models.param import Param

sys.path.insert(0, str(Path(__file__).parent))
from demo import START, END, validate_interval, apply_scenario, run_pipeline, status

def settings(context: {'get_item'}):  # 3 usages
    # Airflow validates Params in the trigger form and exposes the chosen values here.
    return context["params"]

def interval(context: {'get_item'}):  # 2 usages
    cfg = settings(context)
    return cfg["interval_start"], cfg["interval_end"]

def load_source(context):  # 1 usage
    selected_interval = tuple(map(str, validate_interval(*interval(context))))
    scenario = settings(context)["scenario"]
    if scenario == "current":
        # Keep controlled SQL edits made in the PyCharm Database console.
        print("Using current raw tables; no source reload.", flush=True)
    else:
        apply_scenario(scenario)
    return selected_interval

def build(context):  # 1 usage
    scenario = settings(context)["scenario"]
    # Keep one lock over build -> tests -> independent check -> publication.
    run_pipeline(*interval(context), expected_scenario=None if scenario == "current" else scenario)

with DAG(
    dag_id="dwh_pipeline",
    description="PyCharm SQL/dbt -> Airflow UI -> verified publication",
    start_date=datetime(2026, 1, 1),
    schedule=None, catchup=False, max_active_runs=1,
    params={
        "scenario": Param("baseline", type="string",
            enum=["baseline", "duplicate", "overlap", "late", "second-source", "current"],
            title="Source scenario",
            description="baseline resets source data; current keeps SQL edits. Published data is preserved."),
        "interval_start": Param(START, type="string", format="date", title="First included day (UTC)"),
        "interval_end": Param(END, type="string", format="date", title="First excluded day (UTC)"),
    },
    tags={"hse", "livecoding", "dbt"},
) as dag:
    source = PythonOperator(task_id="load_source", python_callable=load_source)
    pipeline = PythonOperator(task_id="build_test_publish", python_callable=build)
    report = PythonOperator(task_id="report_result", python_callable=status, do_xcom_push=False)
    source >> pipeline >> report