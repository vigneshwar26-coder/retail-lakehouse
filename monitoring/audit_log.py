"""Write one audit record per pipeline run into the DuckDB warehouse (schema: audit).

Reads   monitoring/last_silver_run.json      (Spark job summary)
        dbt_project/target/run_results.json  (results of the latest dbt command)
Writes  audit.pipeline_runs  - one row per run (success or failure)
        audit.table_loads    - one row per Silver table per successful run

Run:  python monitoring/audit_log.py --run-id manual_1 --logical-date 2026-11-30
      python monitoring/audit_log.py --run-id x --logical-date 2026-11-30 --status failed --failed-task dbt_test
"""
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

import duckdb

WAREHOUSE = "warehouse/retail.duckdb"
SILVER_SUMMARY = Path("monitoring/last_silver_run.json")
DBT_RESULTS = Path("dbt_project/target/run_results.json")

DDL = """
CREATE SCHEMA IF NOT EXISTS audit;
CREATE TABLE IF NOT EXISTS audit.pipeline_runs (
    run_id VARCHAR, logical_date DATE, status VARCHAR, failed_task VARCHAR,
    silver_rows_in BIGINT, silver_rows_out BIGINT, rows_quarantined BIGINT,
    dbt_tests_passed INTEGER, dbt_tests_warned INTEGER, dbt_tests_failed INTEGER,
    silver_started_at TIMESTAMP, silver_finished_at TIMESTAMP, logged_at TIMESTAMP
);
CREATE TABLE IF NOT EXISTS audit.table_loads (
    run_id VARCHAR, logical_date DATE, table_name VARCHAR,
    rows_in BIGINT, rows_out BIGINT, quarantined BIGINT, deduped_or_merged BIGINT,
    logged_at TIMESTAMP
);
"""


def dbt_test_counts() -> dict:
    if not DBT_RESULTS.exists():
        return {}
    counts = {}
    for r in json.loads(DBT_RESULTS.read_text(encoding="utf-8"))["results"]:
        counts[r["status"]] = counts.get(r["status"], 0) + 1
    return counts


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--run-id", required=True)
    p.add_argument("--logical-date", required=True)
    p.add_argument("--status", default="success", choices=["success", "failed"])
    p.add_argument("--failed-task")
    a = p.parse_args()
    now = datetime.now(timezone.utc).replace(tzinfo=None)

    silver = (json.loads(SILVER_SUMMARY.read_text(encoding="utf-8"))
              if a.status == "success" and SILVER_SUMMARY.exists() else None)
    tables = silver["tables"] if silver else []
    tests = dbt_test_counts() if a.status == "success" else {}

    con = duckdb.connect(WAREHOUSE)
    con.execute(DDL)
    # Idempotent: re-running the audit for the same run replaces its rows
    con.execute("DELETE FROM audit.pipeline_runs WHERE run_id = ?", [a.run_id])
    con.execute("DELETE FROM audit.table_loads WHERE run_id = ?", [a.run_id])
    con.execute(
        "INSERT INTO audit.pipeline_runs VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        [a.run_id, a.logical_date, a.status, a.failed_task,
         sum(t["rows_in"] for t in tables) if tables else None,
         sum(t["rows_out"] for t in tables) if tables else None,
         sum(t["quarantined"] for t in tables) if tables else None,
         tests.get("pass"), tests.get("warn"),
         (tests.get("fail", 0) + tests.get("error", 0)) if tests else None,
         silver["started_at"][:19] if silver else None,
         silver["finished_at"][:19] if silver else None,
         now])
    for t in tables:
        con.execute("INSERT INTO audit.table_loads VALUES (?,?,?,?,?,?,?,?)",
                    [a.run_id, a.logical_date, t["table"], t["rows_in"], t["rows_out"],
                     t["quarantined"], t["deduped_or_merged"], now])

    print(con.execute("SELECT run_id, logical_date, status, silver_rows_in, rows_quarantined, "
                      "dbt_tests_passed, dbt_tests_warned, dbt_tests_failed "
                      "FROM audit.pipeline_runs ORDER BY logged_at DESC LIMIT 5").fetchdf())
    con.close()


if __name__ == "__main__":
    main()
