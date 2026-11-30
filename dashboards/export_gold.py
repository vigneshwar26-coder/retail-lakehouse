"""Publish the Gold marts as Parquet so BI tools never lock the warehouse file.

  warehouse/exports/<table>.parquet  -> Power BI Desktop (Get Data > Parquet)
  s3://gold/<table>.parquet          -> any S3-capable tool (Metabase, DuckDB, Spark)

Run after dbt:  python dashboards/export_gold.py
"""
import os
from pathlib import Path

import duckdb
from dotenv import load_dotenv

load_dotenv()

TABLES = ["dim_date", "dim_customer", "dim_customer_scd2", "dim_product",
          "dim_seller", "fact_orders", "fact_order_items"]
EXPORT_DIR = Path("warehouse/exports")
EXPORT_DIR.mkdir(parents=True, exist_ok=True)

con = duckdb.connect("warehouse/retail.duckdb", read_only=True)
con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute(f"""
    CREATE SECRET minio (
        TYPE S3, KEY_ID '{os.environ["MINIO_ROOT_USER"]}', SECRET '{os.environ["MINIO_ROOT_PASSWORD"]}',
        ENDPOINT '{os.getenv("MINIO_ENDPOINT", "localhost:9000")}',
        URL_STYLE 'path', USE_SSL false, REGION 'us-east-1'
    )
""")

for t in TABLES:
    local = (EXPORT_DIR / f"{t}.parquet").as_posix()
    con.execute(f"COPY marts.{t} TO '{local}' (FORMAT parquet)")
    con.execute(f"COPY marts.{t} TO 's3://gold/{t}.parquet' (FORMAT parquet)")
    rows = con.execute(f"SELECT count(*) FROM marts.{t}").fetchone()[0]
    print(f"published {t:<20} {rows:>9,} rows -> {local} and s3://gold/{t}.parquet")
con.close()
