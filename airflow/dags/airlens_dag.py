"""Run API ingestion, lakehouse processing, dbt, and Gold export in order."""
from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from airflow.sdk import TaskInstance
    from databricks.sdk import WorkspaceClient

import os
import subprocess
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator


AIRFLOW_HOME = Path(os.environ.get("AIRFLOW_HOME", "/opt/airflow"))
DBT_PROJECT_DIR = AIRFLOW_HOME / "dbt" / "airlens"
EXPORT_GOLD_SCRIPT = AIRFLOW_HOME / "serving" / "export_gold.py"


def get_databricks_client() -> WorkspaceClient:
    """Create a token-authenticated client from the worker's environment.

    Read credentials during task execution rather than DAG parsing.
    """
    from databricks.sdk import WorkspaceClient

    return WorkspaceClient(
        host=os.environ["DATABRICKS_HOST"],
        token=os.environ["DATABRICKS_INGEST_LOCAL_TOKEN"],
    )


def ingest_apis() -> list[str]:
    """Run the API fetchers and return this attempt's new JSON paths.

    Paths are relative to LOCAL_LANDING. PythonOperator stores the returned
    list in XCom for the upload task.
    """
    import requests
    from resources import airlens_ingest_local as ingestion

    before = set(ingestion.LOCAL_LANDING.rglob("*.json"))
    run_id = str(uuid.uuid4())[:8]
    fetchers = {
        "openweather": ingestion.fetch_openweather,
        "waqi": ingestion.fetch_waqi,
        "openaq": ingestion.fetch_openaq,
    }
    
    counts = {}
    for source, fetch in fetchers.items():
        # Request exceptions can contain API keys in their URLs; log only the type/status.
        try:
            counts[source] = fetch(run_id)
        except requests.exceptions.RequestException as exc:
            detail = type(exc).__name__
            if exc.response is not None:
                detail += f" (HTTP {exc.response.status_code})"
            raise RuntimeError(f"{source}: {detail}") from None

    after = set(ingestion.LOCAL_LANDING.rglob("*.json"))
    # Keep the tutorial's selection rule: newly created paths, not the latest date folder.
    files = [
        path.relative_to(ingestion.LOCAL_LANDING).as_posix()
        for path in sorted(after - before)
    ]
    print(f"run {run_id}: landed {len(files)} files {counts}")
    return files


def upload_to_volume(ti: TaskInstance) -> int:
    """Upload the landing paths received from ingest_apis through XCom.

    Airflow injects ti at runtime. Return the upload count and fail when
    the upstream task supplied no files.
    """
    from resources.airlens_ingest_local import upload_landing

    # PythonOperator automatically stores a function's return value in XCom.
    files = ti.xcom_pull(task_ids="ingest_apis")
    if not files:
        raise RuntimeError("The ingestion task did not return any landing files")

    return upload_landing(files=files, client=get_databricks_client())


def run_bronze_silver() -> int:
    """Trigger the Databricks Bronze/Silver job and wait up to 30 minutes.

    Return its run ID after verifying SUCCESS. Raise when the job fails,
    is cancelled, or returns no run ID.
    """
    from databricks.sdk.service.jobs import RunResultState

    client = get_databricks_client()
    run = client.jobs.run_now_and_wait(
        job_id=int(os.environ["DATABRICKS_JOB_ID"]),
        timeout=timedelta(minutes=30),
    )

    # A finished job can still have failed or been cancelled.
    state = run.state
    if state is None or state.result_state != RunResultState.SUCCESS:
        result = state.result_state if state is not None else "missing state"
        raise RuntimeError(f"Databricks run {run.run_id} did not succeed: {result}")

    run_id = run.run_id
    if run_id is None:
        raise RuntimeError("Databricks returned a successful run without a run ID")

    print(f"Databricks run {run_id} succeeded")
    return run_id


def run_dbt_build() -> None:
    """Build the local dbt project's seeds, models, and data tests.

    A nonzero process exit fails the Airflow task through check=True.
    """
    subprocess.run(
        ["dbt", "build"],
        cwd=DBT_PROJECT_DIR,
        check=True,
    )


def export_gold() -> None:
    """Run the Gold exporter with the worker's Python interpreter.

    The script writes Parquet snapshots and removes expired snapshot folders.
    A nonzero process exit fails the Airflow task.
    """
    subprocess.run(
        [sys.executable, str(EXPORT_GOLD_SCRIPT)],
        check=True,
    )


DEFAULT_ARGS = {
    "owner": "airlens",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=20),
}


with DAG(
    dag_id="airlens_daily_pipeline",
    description="API ingestion, Volume upload, Bronze/Silver, dbt, and Gold export",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    schedule="0 2 * * *",  # 02:00 UTC, equivalent to 10:00 WITA.
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    tags=["airlens"],
) as dag:
    ingest_task = PythonOperator(
        task_id="ingest_apis",
        python_callable=ingest_apis,
        execution_timeout=timedelta(minutes=30),
    )

    upload_task = PythonOperator(
        task_id="upload_to_volume",
        python_callable=upload_to_volume,
        execution_timeout=timedelta(minutes=20),
    )

    bronze_silver_task = PythonOperator(
        task_id="run_bronze_silver",
        python_callable=run_bronze_silver,
        execution_timeout=timedelta(minutes=35),
    )

    dbt_task = PythonOperator(
        task_id="run_dbt_build",
        python_callable=run_dbt_build,
        execution_timeout=timedelta(minutes=30),
    )

    export_gold_task = PythonOperator(
        task_id="export_gold",
        python_callable=export_gold,
        execution_timeout=timedelta(minutes=20),
    )

    ingest_task >> upload_task >> bronze_silver_task >> dbt_task >> export_gold_task
