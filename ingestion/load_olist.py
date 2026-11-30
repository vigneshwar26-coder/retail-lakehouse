"""Upload the raw Olist CSVs from raw_data/ into the MinIO bronze bucket.

Layout: bronze/olist/<table>/ingest_date=YYYY-MM-DD/<file>.csv
"""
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
    client = get_client()
    ingest_date = date.today().isoformat()

    files = sorted(RAW_DIR.glob("*.csv"))
    if not files:
        raise SystemExit(f"No CSV files found in {RAW_DIR.resolve()}")

    for f in files:
        key = f"olist/{table_name(f)}/ingest_date={ingest_date}/{f.name}"
        client.fput_object(BUCKET, key, str(f), content_type="text/csv")
        size_mb = f.stat().st_size / 1_000_000
        print(f"uploaded {f.name:<45} {size_mb:6.1f} MB -> {key}")

    todays = [
        o.object_name
        for o in client.list_objects(BUCKET, prefix="olist/", recursive=True)
        if f"ingest_date={ingest_date}" in o.object_name
    ]
    print(f"\n{len(todays)} files in {BUCKET}/olist/ for ingest_date={ingest_date}")


if __name__ == "__main__":
    main()
