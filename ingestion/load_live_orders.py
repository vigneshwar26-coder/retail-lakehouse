"""Land live-order batches from data/incoming/ into Bronze, then move them to data/processed/.

bronze/live/<table>/ingest_date=YYYY-MM-DD/<batch_id>.csv
A batch is moved ONLY after all its files uploaded, so a crash mid-way is simply retried.

Run: python ingestion/load_live_orders.py --ingest-date 2026-11-30
"""
import argparse
import shutil
from datetime import date
from pathlib import Path

from minio_client import get_client

INCOMING = Path("data/incoming")
PROCESSED = Path("data/processed")
TABLES = ["customers", "orders", "order_items", "order_payments"]


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--ingest-date", default=date.today().isoformat())
    d = p.parse_args().ingest_date

    batches = sorted(b for b in INCOMING.iterdir() if b.is_dir() and b.name.startswith("batch_" + d.replace("-", "") + "_")) if INCOMING.exists() else []
    if not batches:
        print("No new live-order batches in data/incoming - nothing to load.")
        return

    client = get_client()
    PROCESSED.mkdir(parents=True, exist_ok=True)
    for b in batches:
        missing = [t for t in TABLES if not (b / f"{t}.csv").exists()]
        if missing:
            raise SystemExit(f"{b.name} is incomplete, missing: {missing}")
        for t in TABLES:
            key = f"live/{t}/ingest_date={d}/{b.name}.csv"
            client.fput_object("bronze", key, str(b / f"{t}.csv"), content_type="text/csv")
        shutil.move(str(b), str(PROCESSED / b.name))
        print(f"landed {b.name} -> bronze/live/<table>/ingest_date={d}/ (moved to {PROCESSED})")
    print(f"{len(batches)} batch(es) loaded.")


if __name__ == "__main__":
    main()
