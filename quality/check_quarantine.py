"""Show what is in quarantine, grouped by table and reject reason.

Run: python quality/check_quarantine.py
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
        TYPE S3, KEY_ID '{os.environ["MINIO_ROOT_USER"]}', SECRET '{os.environ["MINIO_ROOT_PASSWORD"]}',
        ENDPOINT '{os.getenv("MINIO_ENDPOINT", "localhost:9000")}',
        URL_STYLE 'path', USE_SSL false, REGION 'us-east-1'
    )
""")

print(f"{'table':<15} {'reject_reason':<24} {'rows':>6}")
for t in TABLES:
    try:
        rows = con.execute(
            f"SELECT _reject_reason, count(*) FROM delta_scan('s3://silver/_quarantine/{t}') "
            "GROUP BY 1 ORDER BY 2 DESC").fetchall()
    except Exception:
        rows = []
    for reason, n in rows:
        print(f"{t:<15} {reason:<24} {n:>6}")
