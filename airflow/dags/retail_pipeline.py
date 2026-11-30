"""Retail Lakehouse - daily medallion pipeline.

Olist + live feed : simulate_live_orders -> check_new_files -> load_to_bronze -> load_live_orders -> bronze_to_silver --+
FX API            : fetch_currency_rates -----------------------------------------------------------------------------+-> fx_to_silver
                    -> dbt_run -> dbt_test -> log_audit -> refresh_dashboard

Backfill safety (see dbt_run): backfill runs full-refresh the incremental model and skip the SCD2 snapshot.
"""
import json
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import ShortCircuitOperator
from airflow.sdk import DAG

PROJECT = "/opt/project"
PY = "/opt/pipeline_venv/bin/python"
DBT = "/opt/pipeline_venv/bin/dbt"
RAW_DIR = Path(PROJECT) / "raw_data"
INCOMING = Path(PROJECT) / "data" / "incoming"
EXPECTED_FILES = 9


def check_new_files() -> bool:
    """Short-circuit the Olist branch if the snapshot files are missing; report live batches."""
    files = sorted(RAW_DIR.glob("*.csv"))
    batches = sorted(b.name for b in INCOMING.iterdir() if b.is_dir()) if INCOMING.exists() else []
    print(f"Olist snapshot files: {len(files)}/{EXPECTED_FILES}")
    print(f"Live-order batches waiting: {len(batches)} {batches}")
    return len(files) == EXPECTED_FILES


def alert_on_failure(context) -> None:
    """Runs after the LAST retry fails: write an alert line + a 'failed' row in the audit table."""
    ti = context["ti"]
    run_date = context.get("ds") or datetime.now(timezone.utc).date().isoformat()
    alert = {
        "time": datetime.now(timezone.utc).isoformat(),
        "dag_id": ti.dag_id,
        "task_id": ti.task_id,
        "run_id": context["run_id"],
        "logical_date": run_date,
        "try_number": ti.try_number,
        "error": str(context.get("exception"))[:500],
    }
    print("PIPELINE ALERT:", json.dumps(alert))
    with open(f"{PROJECT}/monitoring/alerts.jsonl", "a", encoding="utf-8") as f:
        f.write(json.dumps(alert) + "\n")
    subprocess.run([PY, "monitoring/audit_log.py", "--run-id", context["run_id"],
                    "--logical-date", run_date, "--status", "failed",
                    "--failed-task", ti.task_id], cwd=PROJECT, check=False)


default_args = {
    "owner": "data-engineering", "pool": "warehouse",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=45),
    "on_failure_callback": alert_on_failure,
}

# dbt: backfills full-refresh the incremental model and skip the snapshot (snapshots cannot be replayed)
DBT_RUN = (
    DBT + " deps && "
    + DBT + " run --no-partial-parse --exclude dim_customer_scd2"
    + "{% if dag_run.run_type == 'backfill' %} --full-refresh{% endif %}"
    + "{% if dag_run.run_type != 'backfill' %}"
    + " && " + DBT + " snapshot --no-partial-parse"
    + " && " + DBT + " run --no-partial-parse --select dim_customer_scd2"
    + "{% endif %}"
)

with DAG(
    dag_id="retail_pipeline",
    description="Olist files + live feed + FX API -> Bronze -> Silver (Spark/Delta) -> Gold (dbt/DuckDB) -> BI",
    schedule="@daily",
    start_date=datetime(2026, 11, 20, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,          # one run at a time: DuckDB has a single writer
    default_args=default_args,
    params={"live_orders": 300},
    tags=["lakehouse", "olist", "medallion"],
    doc_md=__doc__,
) as dag:

    t_simulate = BashOperator(
        task_id="simulate_live_orders",
        cwd=PROJECT,
        bash_command=PY + " ingestion/generate_orders.py --orders {{ params.live_orders }} --order-date {{ ds }}",
        doc_md="SIMULATION ONLY: stands in for an upstream system dropping new order files.",
    )

    t_check = ShortCircuitOperator(
        task_id="check_new_files",
        python_callable=check_new_files,
        ignore_downstream_trigger_rules=False,   # skip only this branch, not the whole DAG
    )

    t_bronze = BashOperator(
        task_id="load_to_bronze",
        cwd=PROJECT,
        bash_command=PY + " ingestion/load_olist.py --ingest-date {{ ds }}",
    )

    t_live = BashOperator(
        task_id="load_live_orders",
        cwd=PROJECT,
        bash_command=PY + " ingestion/load_live_orders.py --ingest-date {{ ds }}",
    )

    t_silver = BashOperator(
        task_id="bronze_to_silver",
        cwd=PROJECT,
        bash_command=PY + " spark_jobs/bronze_to_silver.py --ingest-date {{ ds }}",
    )

    t_fx_fetch = BashOperator(
        task_id="fetch_currency_rates",
        cwd=PROJECT,
        bash_command=PY + " ingestion/fetch_currency_api.py --ingest-date {{ ds }}",
    )

    t_fx_silver = BashOperator(
        task_id="fx_to_silver",
        cwd=PROJECT,
        bash_command=PY + " spark_jobs/fx_to_silver.py --ingest-date {{ ds }}",
    )

    t_dbt_run = BashOperator(
        task_id="dbt_run",
        cwd=PROJECT + "/dbt_project",
        bash_command=DBT_RUN,
    )

    t_dbt_test = BashOperator(
        task_id="dbt_test",
        cwd=PROJECT + "/dbt_project",
        bash_command=DBT + " test --no-partial-parse",
    )

    t_audit = BashOperator(
        task_id="log_audit",
        cwd=PROJECT,
        bash_command=PY + ' monitoring/audit_log.py --run-id "{{ run_id }}" --logical-date {{ ds }}',
    )

    t_dashboard = BashOperator(
        task_id="refresh_dashboard",
        cwd=PROJECT,
        bash_command=PY + " dashboards/export_gold.py",
    )

    t_simulate >> t_check >> t_bronze >> t_live >> t_silver
    # The two Spark jobs run one after another (they share the laptop's memory)
    [t_silver, t_fx_fetch] >> t_fx_silver >> t_dbt_run
    t_dbt_run >> t_dbt_test >> t_audit >> t_dashboard
