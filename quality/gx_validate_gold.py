"""Great Expectations checks on the published Gold data (the contract BI tools rely on).

Reads  warehouse/exports/<table>.parquet  (written by dashboards/export_gold.py)
Writes monitoring/gx_last_run.json
Exit code 1 if any CRITICAL expectation fails; WARNING failures are reported only.

Runs in its own virtualenv:   .\\venv_gx\\Scripts\\python.exe quality\\gx_validate_gold.py
"""
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import great_expectations as gx
import great_expectations.expectations as gxe
import pandas as pd

EXPORTS = Path("warehouse/exports")
OUT = Path("monitoring/gx_last_run.json")
STATUSES = ["created", "approved", "invoiced", "processing",
            "shipped", "delivered", "canceled", "unavailable"]
BR_STATES = ["AC", "AL", "AP", "AM", "BA", "CE", "DF", "ES", "GO", "MA", "MT", "MS", "MG", "PA",
             "PB", "PR", "PE", "PI", "RJ", "RN", "RS", "RO", "RR", "SC", "SP", "SE", "TO"]


def checks():
    return {
        "fact_orders": [
            ("critical", gxe.ExpectTableRowCountToBeBetween(min_value=99_000, max_value=500_000)),
            ("critical", gxe.ExpectColumnValuesToNotBeNull(column="order_id")),
            ("critical", gxe.ExpectColumnValuesToBeUnique(column="order_id")),
            ("critical", gxe.ExpectColumnValuesToBeInSet(column="order_status", value_set=STATUSES)),
            ("critical", gxe.ExpectColumnValuesToNotBeNull(column="order_value_usd")),
            ("critical", gxe.ExpectColumnValuesToBeBetween(column="review_score", min_value=1, max_value=5)),
            ("warning", gxe.ExpectColumnValuesToBeBetween(column="order_value", min_value=0, max_value=20_000)),
            ("warning", gxe.ExpectColumnValuesToBeBetween(column="delivery_days", min_value=0,
                                                         max_value=90, mostly=0.99)),
            ("warning", gxe.ExpectColumnMeanToBeBetween(column="order_value", min_value=100, max_value=250)),
        ],
        "fact_order_items": [
            ("critical", gxe.ExpectCompoundColumnsToBeUnique(column_list=["order_id", "order_item_id"])),
            ("critical", gxe.ExpectColumnValuesToBeBetween(column="price", min_value=0.01)),
            ("critical", gxe.ExpectColumnValuesToNotBeNull(column="product_key")),
            ("warning", gxe.ExpectColumnValuesToBeBetween(column="freight_value", min_value=0, max_value=500)),
        ],
        "dim_customer": [
            ("critical", gxe.ExpectColumnValuesToBeUnique(column="customer_unique_id")),
            ("critical", gxe.ExpectColumnValuesToBeInSet(column="state", value_set=BR_STATES)),
            ("warning", gxe.ExpectColumnValuesToBeBetween(column="total_orders", min_value=1, max_value=50)),
        ],
    }


def main() -> None:
    context = gx.get_context()                      # in-memory context, no config files needed
    source = context.data_sources.add_pandas("gold")
    results, critical_failures = [], 0

    print(f"{'table':<17} {'level':<9} {'expectation':<44} {'column':<22} {'result':<6} observed")
    for table, expectations in checks().items():
        df = pd.read_parquet(EXPORTS / f"{table}.parquet")
        batch = (source.add_dataframe_asset(name=table)
                       .add_batch_definition_whole_dataframe(f"{table}_all")
                       .get_batch(batch_parameters={"dataframe": df}))
        for level, expectation in expectations:
            res = batch.validate(expectation).to_json_dict()
            cfg = res["expectation_config"]
            kwargs = cfg.get("kwargs", {})
            column = kwargs.get("column") or ",".join(kwargs.get("column_list", [])) or "-"
            detail = res.get("result", {})
            observed = detail.get("observed_value", detail.get("unexpected_percent"))
            ok = bool(res["success"])
            if level == "critical" and not ok:
                critical_failures += 1
            results.append({"table": table, "level": level, "expectation": cfg["type"],
                            "column": column, "success": ok, "observed": observed})
            obs = f"{observed:.2f}" if isinstance(observed, float) else observed
            print(f"{table:<17} {level:<9} {cfg['type']:<44} {column:<22} "
                  f"{'PASS' if ok else 'FAIL':<6} {obs}")

    summary = {
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "expectations": len(results),
        "passed": sum(r["success"] for r in results),
        "critical_failures": critical_failures,
        "warning_failures": sum(1 for r in results if r["level"] == "warning" and not r["success"]),
        "results": results,
    }
    OUT.parent.mkdir(exist_ok=True)
    OUT.write_text(json.dumps(summary, indent=2, default=str), encoding="utf-8")
    print(f"\n{summary['passed']}/{summary['expectations']} passed, "
          f"{critical_failures} critical failure(s), {summary['warning_failures']} warning(s). "
          f"Saved to {OUT}")
    sys.exit(1 if critical_failures else 0)


if __name__ == "__main__":
    main()
