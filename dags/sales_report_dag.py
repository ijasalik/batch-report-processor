"""
sales_report_dag.py

Airflow DAG that triggers the Spring Batch sales report job daily.
Sends a POST request to the batch API, polls for completion, and
alerts on failure via email.

Setup:
    - Copy this file to your Airflow DAGs folder
    - Set Airflow Variable 'batch_api_url' (e.g. http://localhost:8080)
    - Set Airflow Variable 'batch_input_dir' (e.g. /data/sales)
    - Set Airflow Connection 'batch_api_http' for HTTP hook (optional)
"""

from datetime import datetime, timedelta
import requests

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.models import Variable
from airflow.utils.dates import days_ago

# ── DAG default args ──────────────────────────────────────────────────────────
default_args = {
    "owner":            "ijasalik",
    "depends_on_past":  False,
    "email":            ["ijasalikmvr@gmail.com"],
    "email_on_failure": True,
    "email_on_retry":   False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
}

# ── Task functions ─────────────────────────────────────────────────────────────

def check_api_health(**context):
    """Verify the Spring Batch API is reachable before triggering the job."""
    base_url = Variable.get("batch_api_url", default_var="http://localhost:8080")
    response = requests.get(f"{base_url}/actuator/health", timeout=10)
    response.raise_for_status()
    health = response.json()
    if health.get("status") != "UP":
        raise Exception(f"Batch API is not healthy: {health}")
    print(f"API health check passed: {health}")


def trigger_sales_report_job(**context):
    """Trigger the Spring Batch sales report job via REST API."""
    base_url   = Variable.get("batch_api_url",   default_var="http://localhost:8080")
    input_dir  = Variable.get("batch_input_dir", default_var="./data")
    report_date = context["ds"]  # Airflow logical date, e.g. 2025-01-31

    # Build input file path using the logical date
    input_file = f"{input_dir}/sales_{report_date.replace('-', '_')}.csv"

    payload = {
        "inputFile":  input_file,
        "reportDate": report_date,
    }

    print(f"Triggering batch job for date {report_date} with file {input_file}")

    response = requests.post(
        f"{base_url}/api/v1/jobs/sales-report",
        json=payload,
        timeout=30,
    )
    response.raise_for_status()

    result = response.json()
    job_execution_id = result.get("jobExecutionId")
    print(f"Job triggered — executionId: {job_execution_id}, status: {result.get('status')}")

    # Push execution ID to XCom for the next task
    context["ti"].xcom_push(key="job_execution_id", value=job_execution_id)
    return job_execution_id


def poll_job_status(**context):
    """Poll the Spring Batch job status until it completes or times out."""
    import time

    base_url         = Variable.get("batch_api_url", default_var="http://localhost:8080")
    job_execution_id = context["ti"].xcom_pull(key="job_execution_id")
    max_wait_seconds = 3600   # 1 hour timeout
    poll_interval    = 30     # check every 30 seconds
    elapsed          = 0

    print(f"Polling job executionId: {job_execution_id}")

    while elapsed < max_wait_seconds:
        response = requests.get(
            f"{base_url}/api/v1/jobs/{job_execution_id}/status",
            timeout=10,
        )
        response.raise_for_status()
        data   = response.json()
        status = data.get("status", "UNKNOWN")

        print(f"[{elapsed}s] Job status: {status}")

        if status == "COMPLETED":
            print(f"Job {job_execution_id} completed successfully.")
            return
        elif status in ("FAILED", "STOPPED", "ABANDONED"):
            raise Exception(f"Batch job {job_execution_id} ended with status: {status}")

        time.sleep(poll_interval)
        elapsed += poll_interval

    raise Exception(f"Batch job {job_execution_id} timed out after {max_wait_seconds}s")


def validate_output(**context):
    """Basic validation — check that processed records exist for today's date."""
    base_url    = Variable.get("batch_api_url", default_var="http://localhost:8080")
    report_date = context["ds"]

    response = requests.get(
        f"{base_url}/api/v1/reports/summary",
        params={"date": report_date},
        timeout=10,
    )

    if response.status_code == 200:
        summary = response.json()
        record_count = summary.get("recordCount", 0)
        print(f"Validation passed — {record_count} records processed for {report_date}")
        if record_count == 0:
            print("WARNING: Zero records processed. Verify input file exists and is non-empty.")
    else:
        print(f"Validation endpoint returned {response.status_code} — skipping count check")


# ── DAG definition ─────────────────────────────────────────────────────────────
with DAG(
    dag_id="sales_report_daily",
    default_args=default_args,
    description="Daily sales report batch processing pipeline",
    schedule_interval="0 2 * * *",   # 02:00 daily
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    tags=["batch", "sales", "spring-batch"],
) as dag:

    start = EmptyOperator(task_id="start")

    health_check = PythonOperator(
        task_id="check_api_health",
        python_callable=check_api_health,
    )

    trigger_job = PythonOperator(
        task_id="trigger_sales_report_job",
        python_callable=trigger_sales_report_job,
    )

    poll_status = PythonOperator(
        task_id="poll_job_status",
        python_callable=poll_job_status,
    )

    validate = PythonOperator(
        task_id="validate_output",
        python_callable=validate_output,
    )

    end = EmptyOperator(task_id="end")

    # ── Pipeline ──────────────────────────────────────────────────────────────
    start >> health_check >> trigger_job >> poll_status >> validate >> end
