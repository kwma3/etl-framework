"""
Unit tests for the Airflow POC (`airflow/dags/etl_dags.py`).

Uses lightweight in-memory stubs for Airflow, S3, and DynamoDB so the tests run
fast without requiring Docker or LocalStack to be active.
"""

import importlib.util
import io
import json
import os
import sys
import types
from unittest.mock import MagicMock, patch

import pytest

ROOT_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
SRC_DIR = os.path.join(ROOT_DIR, "src")
DAG_FILE = os.path.join(ROOT_DIR, "airflow", "dags", "etl_dags.py")

if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)


def _load_etl_dags_module():
    """Loads `airflow/dags/etl_dags.py` with minimal Airflow stubs if needed."""
    os.environ["ETL_SRC_DIR"] = SRC_DIR
    import boto3  # noqa: F401 - pre-import before patch.dict(sys.modules)
    import framework.context  # noqa: F401
    import framework.dispatcher  # noqa: F401

    class FakeOperator:
        def __init__(self, task_id, python_callable, op_kwargs=None, outlets=None, **_):
            self.task_id = task_id
            self.python_callable = python_callable
            self.op_kwargs = op_kwargs or {}
            self.outlets = outlets or []
            self.downstream = []

        def __rshift__(self, other):
            self.downstream.append(other)
            return other

    class FakeDAG:
        def __init__(self, dag_id, description="", tags=None, schedule=None, **_):
            self.dag_id = dag_id
            self.description = description
            self.tags = tags or []
            self.schedule = schedule
            self.tasks = []

        def __enter__(self):
            FakeDAG._active = self
            return self

        def __exit__(self, *_):
            FakeDAG._active = None

    FakeDAG._active = None

    class FakePythonOperator(FakeOperator):
        def __init__(self, **kwargs):
            super().__init__(**kwargs)
            if FakeDAG._active is not None:
                FakeDAG._active.tasks.append(self)

    class FakeDataset:
        def __init__(self, uri):
            self.uri = uri

    airflow_mod = types.ModuleType("airflow")
    airflow_mod.DAG = FakeDAG
    datasets_mod = types.ModuleType("airflow.datasets")
    datasets_mod.Dataset = FakeDataset
    operators_mod = types.ModuleType("airflow.operators")
    python_mod = types.ModuleType("airflow.operators.python")
    python_mod.PythonOperator = FakePythonOperator

    with patch.dict(
        sys.modules,
        {
            "airflow": airflow_mod,
            "airflow.datasets": datasets_mod,
            "airflow.operators": operators_mod,
            "airflow.operators.python": python_mod,
        },
    ):
        spec = importlib.util.spec_from_file_location("etl_dags_under_test", DAG_FILE)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod


class InMemoryAWS:
    """Minimal S3 + DynamoDB mock backing ETLContext during unit tests."""

    def __init__(self):
        self.s3_objects = {}
        self.ddb_items = {}

    def client(self, service_name, **_):
        if service_name == "s3":
            s3 = MagicMock()
            s3.put_object.side_effect = self._put_object
            s3.get_object.side_effect = self._get_object
            return s3
        if service_name == "dynamodb":
            ddb = MagicMock()
            ddb.update_item.side_effect = self._update_item
            ddb.put_item.side_effect = self._put_item
            return ddb
        raise ValueError(f"Unsupported mock service: {service_name}")

    def _put_object(self, Bucket, Key, Body, **_):
        self.s3_objects[(Bucket, Key)] = Body.encode("utf-8") if isinstance(Body, str) else Body

    def _get_object(self, Bucket, Key):
        data = self.s3_objects[(Bucket, Key)]
        return {"Body": io.BytesIO(data)}

    def _put_item(self, TableName, Item):
        key = (Item["job_id"]["S"], Item["timestamp"]["S"])
        self.ddb_items[key] = dict(Item)

    def _update_item(self, TableName, Key, ExpressionAttributeValues, **_):
        key = (Key["job_id"]["S"], Key["timestamp"]["S"])
        item = self.ddb_items.setdefault(key, {"job_id": Key["job_id"], "timestamp": Key["timestamp"]})
        if ":status" in ExpressionAttributeValues:
            item["status"] = ExpressionAttributeValues[":status"]
        if ":tname" in ExpressionAttributeValues:
            item["current_task"] = ExpressionAttributeValues[":tname"]


@pytest.fixture(scope="module")
def etl_dags_module():
    return _load_etl_dags_module()


def test_airflow_dags_discovered_and_chained(etl_dags_module):
    """Verify DAGs are dynamically generated for all registered jobs with extract >> transform >> load."""
    mod = etl_dags_module

    for job_name in ("customer_orders", "user_activity"):
        dag_id = f"etl_{job_name}"
        assert hasattr(mod, dag_id), f"Missing DAG {dag_id}"
        dag = getattr(mod, dag_id)
        task_ids = [t.task_id for t in dag.tasks]
        assert task_ids == ["extract", "transform", "load"]
        assert dag.tasks[0].downstream == [dag.tasks[1]]
        assert dag.tasks[1].downstream == [dag.tasks[2]]
        assert dag.tasks[0].op_kwargs["is_final"] is False
        assert dag.tasks[1].op_kwargs["is_final"] is False
        assert dag.tasks[2].op_kwargs["is_final"] is True


def test_dataset_triggered_downstream_dag(etl_dags_module):
    """Verify etl_customer_orders produces CUSTOMER_ORDERS_DATASET and etl_orders_downstream_report consumes it."""
    mod = etl_dags_module
    dataset = mod.CUSTOMER_ORDERS_DATASET
    assert dataset.uri == "s3://etl-framework-processed-dev/customer_orders"

    # Producer: load task of etl_customer_orders
    orders_dag = mod.etl_customer_orders
    assert orders_dag.tasks[2].outlets == [dataset]

    # Consumer: etl_orders_downstream_report
    downstream_dag = mod.etl_orders_downstream_report
    assert downstream_dag.schedule == [dataset]
    assert [t.task_id for t in downstream_dag.tasks] == [
        "aggregate_latest_orders",
        "publish_orders_report",
    ]
    assert downstream_dag.tasks[0].downstream == [downstream_dag.tasks[1]]


@pytest.mark.parametrize(
    "job_name,expected_s3_suffix",
    [
        ("customer_orders", "clean_orders.json"),
        ("user_activity", "clean_activity.json"),
    ],
)
def test_airflow_dag_execution_via_xcom(etl_dags_module, job_name, expected_s3_suffix):
    """Run all 3 tasks of a DAG using XCom state passing and verify S3 + DynamoDB results."""
    mod = etl_dags_module
    dag = getattr(mod, f"etl_{job_name}")

    aws = InMemoryAWS()
    xcom_store = {}

    dag_run = MagicMock()
    dag_run.run_id = "manual__2026-12-05T08:00:00+00:00"
    dag_run.conf = {"job_id": f"test-af-{job_name}", "parameters": {}}

    ti = MagicMock()
    ti.xcom_pull.side_effect = lambda task_ids: xcom_store.get(task_ids)

    with patch("boto3.client", side_effect=aws.client):
        for task in dag.tasks:
            result = task.python_callable(
                dag_run=dag_run,
                ti=ti,
                **task.op_kwargs,
            )
            xcom_store[task.task_id] = result
            assert result["statusCode"] == 200

    processed_key = f"processed/test-af-{job_name}/{expected_s3_suffix}"
    assert ("etl-framework-processed-dev", processed_key) in aws.s3_objects
    saved = json.loads(aws.s3_objects[("etl-framework-processed-dev", processed_key)].decode("utf-8"))
    assert saved["job_id"] == f"test-af-{job_name}"

    assert len(aws.ddb_items) == 1
    ddb_record = next(iter(aws.ddb_items.values()))
    assert ddb_record["status"]["S"] == "COMPLETED"
    assert ddb_record["current_task"]["S"] == "load"
