"""
Dynamic Airflow DAG generator for the Extensible Python ETL Framework.

Auto-discovers all jobs registered in `src/jobs/` via JobRegistry and creates
one Airflow DAG (`etl_<job_name>`) per registered job, chaining its ETLTasks
sequentially and passing state between tasks via Airflow XCom.
"""

from datetime import datetime, timezone
import os
import re
import sys
from typing import Any, Dict, Optional

SRC_DIR = os.environ.get("ETL_SRC_DIR", "/opt/airflow/src")
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.python import PythonOperator

from framework.dispatcher import TaskDispatcher
from framework.registry import JobRegistry
import jobs  # noqa: F401 - triggers auto-discovery of all src/jobs/*.py

CUSTOMER_ORDERS_DATASET = Dataset("s3://etl-framework-processed-dev/customer_orders")


def _sanitize_job_id(raw_id: str) -> str:
    """Normalizes an Airflow run_id into a safe S3 key prefix."""
    return re.sub(r"[^a-zA-Z0-9_-]", "-", raw_id)


def execute_airflow_task(
    job_name: str,
    task_name: str,
    prev_task_name: Optional[str] = None,
    is_final: bool = False,
    **kwargs: Any,
) -> Dict[str, Any]:
    """
    Airflow PythonOperator callable that adapts Airflow's DagRun / XCom context
    into the framework's unified TaskDispatcher.dispatch() payload.
    """
    dag_run = kwargs.get("dag_run")
    ti = kwargs.get("ti")

    conf: Dict[str, Any] = (getattr(dag_run, "conf", None) or {}) if dag_run else {}
    run_id = getattr(dag_run, "run_id", None) or f"manual-{int(datetime.now(timezone.utc).timestamp())}"
    job_id = conf.get("job_id") or f"af-{_sanitize_job_id(run_id)}"
    parameters = conf.get("parameters", {})

    incoming_state: Dict[str, Any] = {}
    if prev_task_name and ti is not None:
        prev_result = ti.xcom_pull(task_ids=prev_task_name)
        if isinstance(prev_result, dict):
            incoming_state = prev_result.get("context", {})

    payload = {
        "job_name": job_name,
        "task_name": task_name,
        "job_id": job_id,
        "parameters": parameters,
        "context": incoming_state,
        "is_final": is_final,
    }
    return TaskDispatcher.dispatch(payload)


def create_etl_dag(job_meta: Dict[str, Any]) -> DAG:
    """Builds an Airflow DAG for a single registered ETLJob."""
    job_name = job_meta["name"]
    task_names = job_meta["tasks"]
    dag_id = f"etl_{job_name}"

    dag = DAG(
        dag_id=dag_id,
        description=job_meta.get("description", f"ETL pipeline for {job_name}"),
        start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
        schedule=None,
        catchup=False,
        tags=["etl-framework", "poc"],
    )

    with dag:
        prev_operator = None
        prev_task_name = None
        for idx, task_name in enumerate(task_names):
            is_final = idx == len(task_names) - 1
            outlets = [CUSTOMER_ORDERS_DATASET] if (job_name == "customer_orders" and is_final) else []
            operator = PythonOperator(
                task_id=task_name,
                python_callable=execute_airflow_task,
                op_kwargs={
                    "job_name": job_name,
                    "task_name": task_name,
                    "prev_task_name": prev_task_name,
                    "is_final": is_final,
                },
                outlets=outlets,
            )
            if prev_operator is not None:
                prev_operator >> operator
            prev_operator = operator
            prev_task_name = task_name

    return dag


for _job_meta in JobRegistry.list_jobs():
    _dag = create_etl_dag(_job_meta)
    globals()[_dag.dag_id] = _dag


# ---------------------------------------------------------------------------
# Dataset-Triggered Downstream DAG
# Automatically runs whenever `etl_customer_orders` completes its `load` task
# and updates CUSTOMER_ORDERS_DATASET.
# ---------------------------------------------------------------------------

def aggregate_latest_orders(**kwargs: Any) -> Dict[str, Any]:
    """Reads the most recent clean_orders.json from S3 and computes a summary."""
    import json
    import boto3

    endpoint_url = os.environ.get("AWS_ENDPOINT_URL")
    region = os.environ.get("AWS_REGION", "us-east-1")
    bucket = os.environ.get("PROCESSED_BUCKET", "etl-framework-processed-dev")
    s3 = boto3.client("s3", endpoint_url=endpoint_url, region_name=region)

    resp = s3.list_objects_v2(Bucket=bucket, Prefix="processed/")
    order_keys = [
        obj for obj in resp.get("Contents", [])
        if obj["Key"].endswith("clean_orders.json")
    ]
    if not order_keys:
        return {"status": "NO_DATA", "orders_count": 0, "total_revenue": 0.0}

    latest_obj = max(order_keys, key=lambda o: o["LastModified"])
    body = s3.get_object(Bucket=bucket, Key=latest_obj["Key"])["Body"].read().decode("utf-8")
    data = json.loads(body)
    orders = data.get("orders", [])
    total_revenue = round(sum(o.get("amount", 0.0) for o in orders), 2)

    return {
        "source_key": latest_obj["Key"],
        "source_job_id": data.get("job_id"),
        "orders_count": len(orders),
        "total_revenue": total_revenue,
    }


def publish_orders_report(**kwargs: Any) -> Dict[str, Any]:
    """Publishes the downstream analytics report back to S3."""
    import json
    import boto3

    ti = kwargs.get("ti")
    summary = ti.xcom_pull(task_ids="aggregate_latest_orders") if ti else {}

    endpoint_url = os.environ.get("AWS_ENDPOINT_URL")
    region = os.environ.get("AWS_REGION", "us-east-1")
    bucket = os.environ.get("PROCESSED_BUCKET", "etl-framework-processed-dev")
    s3 = boto3.client("s3", endpoint_url=endpoint_url, region_name=region)

    report = {
        "report_name": "orders_downstream_summary",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "triggered_by_dataset": CUSTOMER_ORDERS_DATASET.uri,
        "summary": summary,
    }
    s3.put_object(
        Bucket=bucket,
        Key="reports/latest_orders_summary.json",
        Body=json.dumps(report, indent=2),
        ContentType="application/json",
    )
    print(f"Published downstream report: {report}")
    return report


etl_orders_downstream_report = DAG(
    dag_id="etl_orders_downstream_report",
    description="Downstream analytics DAG auto-triggered by CUSTOMER_ORDERS_DATASET when etl_customer_orders finishes",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule=[CUSTOMER_ORDERS_DATASET],
    catchup=False,
    tags=["etl-framework", "poc", "dataset"],
)

with etl_orders_downstream_report:
    _agg_task = PythonOperator(
        task_id="aggregate_latest_orders",
        python_callable=aggregate_latest_orders,
    )
    _pub_task = PythonOperator(
        task_id="publish_orders_report",
        python_callable=publish_orders_report,
    )
    _agg_task >> _pub_task
