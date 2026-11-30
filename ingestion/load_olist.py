"""Upload the raw Olist CSVs from raw_data/ into the MinIO bronze bucket.

Layout: bronze/olist/<table>/ingest_date=YYYY-MM-DD/<file>.csv
Run:    python ingestion/load_olist.py                          (today)
        python ingestion/load_olist.py --ingest-date 2026-11-28 (backfill a day)
"""
import argparse
from datetime import date
from pathlib import Path

from minio_client import get_client

BUCKET = "bronze"
RAW_DIR = Path("raw_data")


def table_name(file: Path) -> str:
    """olist_orders_dataset.csv -> orders"""
    name = file.stem
    if name.startswith("olist_"):
        name = name[len("olist_"):]
    if name.endswith("_dataset"):
        name = name[: -len("_dataset")]
    return name


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--ingest-date", default=date.today().isoformat(),
                        help="Load date folder to write to (YYYY-MM-DD)")
    ingest_date = parser.parse_args().ingest_date

    files = sorted(RAW_DIR.glob("*.csv"))
    if not files:
        raise SystemExit(f"No CSV files found in {RAW_DIR.resolve()}")

    client = get_client()
    for f in files:
        key = f"olist/{table_name(f)}/ingest_date={ingest_date}/{f.name}"
        client.fput_object(BUCKET, key, str(f), content_type="text/csv")
        print(f"uploaded {f.name:<45} {f.stat().st_size / 1_000_000:6.1f} MB -> {key}")

    loaded = [o for o in client.list_objects(BUCKET, prefix="olist/", recursive=True)
              if f"ingest_date={ingest_date}" in o.object_name]
    print(f"\n{len(loaded)} files in {BUCKET}/olist/ for ingest_date={ingest_date}")
    if len(loaded) != len(files):
        raise SystemExit("Upload count mismatch - failing so Airflow retries")


if __name__ == "__main__":
    main()
