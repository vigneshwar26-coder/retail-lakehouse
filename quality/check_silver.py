"""Read the Silver Delta tables from MinIO with DuckDB (no Spark needed).

Used as a reconciliation check, and proves dbt + DuckDB can read Silver.
Run:  python quality/check_silver.py
"""
import os

import duckdb
from dotenv import load_dotenv

load_dotenv()

TABLES = ["customers", "sellers", "products", "geolocation",
          "orders", "order_items", "order_payments", "order_reviews"]

con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs; INSTALL delta; LOAD delta;")
con.execute(f"""
    CREATE SECRET minio (
        TYPE S3,
        KEY_ID '{os.environ["MINIO_ROOT_USER"]}',
        SECRET '{os.environ["MINIO_ROOT_PASSWORD"]}',
        ENDPOINT '{os.getenv("MINIO_ENDPOINT", "localhost:9000")}',
        URL_STYLE 'path',
        USE_SSL false,
        REGION 'us-east-1'
    )
""")

print(f"{'table':<15} {'rows':>10}")
for t in TABLES:
    n = con.execute(f"SELECT count(*) FROM delta_scan('s3://silver/{t}')").fetchone()[0]
    print(f"{t:<15} {n:>10,}")
