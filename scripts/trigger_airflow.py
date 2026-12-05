#!/usr/bin/env python3
"""
CLI tool to list and trigger Airflow ETL DAGs for the Airflow POC.
Talks to the Airflow REST API on http://localhost:8081/api/v1.
"""

import argparse
import base64
import json
import os
import sys
import time
from typing import Optional
import urllib.error
import urllib.request
import uuid

AIRFLOW_URL = os.environ.get("AIRFLOW_API_URL", "http://localhost:8081/api/v1")
AIRFLOW_USER = os.environ.get("AIRFLOW_USER", "admin")
AIRFLOW_PASSWORD = os.environ.get("AIRFLOW_PASSWORD", "admin")


def _api_request(method: str, path: str, body: Optional[dict] = None) -> dict:
    url = f"{AIRFLOW_URL}{path}"
    token = base64.b64encode(f"{AIRFLOW_USER}:{AIRFLOW_PASSWORD}".encode("utf-8")).decode("ascii")
    headers = {
        "Authorization": f"Basic {token}",
        "Content-Type": "application/json",
        "Accept": "application/json",
    }
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        detail = e.read().decode("utf-8", errors="replace")
        print(f"Airflow API error ({e.code}) on {method} {path}: {detail}", file=sys.stderr)
        sys.exit(1)
    except urllib.error.URLError as e:
        print(f"Could not reach Airflow API at {AIRFLOW_URL}: {e.reason}", file=sys.stderr)
        print("Hint: Start the Airflow POC first with 'make up airflow'", file=sys.stderr)
        sys.exit(1)


def list_dags() -> None:
    resp = _api_request("GET", "/dags?tags=etl-framework")
    dags = resp.get("dags", [])
    print("\n=== Registered Airflow ETL DAGs ===")
    if not dags:
        print("  (No etl-framework DAGs loaded yet. Wait a few seconds for scheduler parsing.)")
        return
    for d in dags:
        paused = "PAUSED" if d.get("is_paused") else "ACTIVE"
        print(f"  - {d['dag_id']} [{paused}]: {d.get('description', '')}")


def trigger_dag(job_name: str, params: dict) -> None:
    dag_id = job_name if job_name.startswith("etl_") else f"etl_{job_name}"
    job_id = f"af-{uuid.uuid4().hex[:8]}"

    # Ensure DAG is unpaused before triggering
    _api_request("PATCH", f"/dags/{dag_id}", {"is_paused": False})

    payload = {
        "dag_run_id": job_id,
        "conf": {
            "job_id": job_id,
            "parameters": params,
        },
    }
    print(f"Triggering Airflow DAG '{dag_id}' (job_id={job_id})...")
    run = _api_request("POST", f"/dags/{dag_id}/dagRuns", payload)
    dag_run_id = run["dag_run_id"]
    print(f"DAG Run ID : {dag_run_id}")
    print(f"Airflow UI : http://localhost:8081/dags/{dag_id}/grid")

    print("Waiting for DAG run to complete...", end="", flush=True)
    state = run.get("state", "queued")
    for _ in range(90):
        status = _api_request("GET", f"/dags/{dag_id}/dagRuns/{dag_run_id}")
        state = status.get("state", "unknown")
        if state in ("success", "failed"):
            break
        print(".", end="", flush=True)
        time.sleep(2)

    print(f"\nExecution finished with state: {state.upper()}")
    if state != "success":
        sys.exit(1)


def main() -> None:
    parser = argparse.ArgumentParser(description="Trigger or list Airflow ETL POC DAGs")
    parser.add_argument("--list", action="store_true", help="List available ETL DAGs in Airflow")
    parser.add_argument("--job", default="customer_orders", help="Job name (e.g. customer_orders, user_activity)")
    parser.add_argument("--params", default="{}", help="JSON parameters string")
    args = parser.parse_args()

    if args.list:
        list_dags()
        return

    try:
        params = json.loads(args.params)
    except json.JSONDecodeError as e:
        print(f"Invalid JSON for --params: {e}", file=sys.stderr)
        sys.exit(1)

    trigger_dag(args.job, params)


if __name__ == "__main__":
    main()
