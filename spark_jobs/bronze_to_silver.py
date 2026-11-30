"""Bronze -> Silver: clean, type, validate and dedupe the Olist tables (+ live order batches).

Reads raw CSVs : s3a://bronze/olist/<table>/ingest_date=<date>/      (full snapshot)
                 s3a://bronze/live/<table>/ingest_date<=<date>/       (all live batches so far)
Writes Delta   : s3a://silver/<table>
Bad rows       : s3a://silver/_quarantine/<table>  (with _reject_reason)

Silver and quarantine are fully recomputed from Bronze on every run, so re-runs
and backfills are idempotent.

Run from the project folder:
    python spark_jobs/bronze_to_silver.py                        # latest bronze load
    python spark_jobs/bronze_to_silver.py --ingest-date 2026-11-30
"""
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from utils import get_spark

BRONZE = "s3a://bronze/olist"
LIVE = "s3a://bronze/live"
SILVER = "s3a://silver"
QUARANTINE = f"{SILVER}/_quarantine"
TS_FORMAT = "yyyy-MM-dd HH:mm:ss"
KEEP_META = {"_ingest_date", "_source_file", "_reject_reason"}
ORDER_STATUSES = ["created", "approved", "invoiced", "processing",
                  "shipped", "delivered", "canceled", "unavailable"]
LIVE_TABLES = ["customers", "orders", "order_items", "order_payments"]


# ----------------------------------------------------------------- helpers

def _fs_path(spark: SparkSession, path: str):
    jvm = spark.sparkContext._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p, p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())


def latest_ingest_date(spark: SparkSession) -> str:
    """Newest ingest_date=YYYY-MM-DD folder under bronze/olist/orders."""
    p, fs = _fs_path(spark, f"{BRONZE}/orders/")
    dates = [s.getPath().getName().split("=", 1)[1]
             for s in fs.listStatus(p)
             if s.getPath().getName().startswith("ingest_date=")]
    if not dates:
        raise SystemExit("No bronze loads found. Run ingestion/load_olist.py first.")
    return max(dates)


def _clean_text(df: DataFrame) -> DataFrame:
    for c, t in df.dtypes:
        if t == "string":
            df = df.withColumn(c, F.when(F.trim(c) == "", None).otherwise(F.trim(c)))
    return df


def _csv_reader(spark: SparkSession):
    return (spark.read
            .option("header", True)
            .option("multiLine", True)   # review comments contain line breaks
            .option("escape", '"'))      # quotes inside text are written as ""


def read_bronze(spark: SparkSession, table: str, ingest_date: str) -> DataFrame:
    """One Olist snapshot table: all-text columns, trimmed, blanks -> NULL, plus lineage."""
    df = _clean_text(_csv_reader(spark).csv(f"{BRONZE}/{table}/ingest_date={ingest_date}/"))
    return (df.withColumn("_ingest_date", F.lit(ingest_date).cast("date"))
              .withColumn("_source_file", F.input_file_name()))


def read_live(spark: SparkSession, table: str, ingest_date: str):
    """All live batches landed on or before ingest_date (None if there are none yet)."""
    p, fs = _fs_path(spark, f"{LIVE}/{table}/")
    if not fs.exists(p):
        return None
    df = (_csv_reader(spark).csv(f"{LIVE}/{table}/")
          .withColumn("_ingest_date", F.col("ingest_date").cast("date"))
          .drop("ingest_date")
          .filter(F.col("_ingest_date") <= F.lit(ingest_date).cast("date")))
    return _clean_text(df).withColumn("_source_file", F.input_file_name())


def to_ts(col: str):
    return F.to_timestamp(F.col(col), TS_FORMAT)


def to_int(col: str):
    return F.col(col).cast("double").cast("int")   # handles "40" and "40.0"


def exists_in(df: DataFrame, col: str, parent: DataFrame, parent_col: str, flag: str) -> DataFrame:
    """Add boolean column `flag`: does df.col exist in parent.parent_col?"""
    keys = parent.select(F.col(parent_col).alias(flag)).distinct()
    return (df.join(F.broadcast(keys), F.col(col) == F.col(flag), "left")
              .withColumn(flag, F.col(flag).isNotNull()))


def split_valid(df: DataFrame, rules):
    """rules = [(reason, bad_condition), ...]. First matching rule wins.
    Returns (good_rows, bad_rows_with__reject_reason)."""
    reason = F.lit(None).cast("string")
    for name, bad in reversed(rules):
        reason = F.when(bad, F.lit(name)).otherwise(reason)
    flagged = df.withColumn("_reject_reason", reason)
    helpers = [c for c in flagged.columns if c.startswith("_") and c not in KEEP_META]
    flagged = flagged.drop(*helpers).cache()
    good = flagged.filter(F.col("_reject_reason").isNull()).drop("_reject_reason")
    bad = flagged.filter(F.col("_reject_reason").isNotNull())
    return good, bad


def write_table(df: DataFrame, name: str) -> None:
    (df.withColumn("_processed_at", F.current_timestamp())
       .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .save(f"{SILVER}/{name}"))


def write_quarantine(bad: DataFrame, name: str) -> None:
    """Quarantine is recomputed with Silver on every run, so a full overwrite is idempotent."""
    (bad.withColumn("_quarantined_at", F.current_timestamp())
        .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        .partitionBy("_ingest_date").save(f"{QUARANTINE}/{name}"))


# ----------------------------------------------------------------- tables

def clean_customers(raw):
    df = (raw.withColumn("customer_zip_code_prefix", F.lpad("customer_zip_code_prefix", 5, "0"))
             .withColumn("customer_city", F.lower("customer_city"))
             .withColumn("customer_state", F.upper("customer_state")))
    good, bad = split_valid(df, [
        ("null_customer_id", F.col("customer_id").isNull()),
        ("null_customer_unique_id", F.col("customer_unique_id").isNull()),
    ])
    return good.dropDuplicates(["customer_id"]), bad


def clean_sellers(raw):
    df = (raw.withColumn("seller_zip_code_prefix", F.lpad("seller_zip_code_prefix", 5, "0"))
             .withColumn("seller_city", F.lower("seller_city"))
             .withColumn("seller_state", F.upper("seller_state")))
    good, bad = split_valid(df, [("null_seller_id", F.col("seller_id").isNull())])
    return good.dropDuplicates(["seller_id"]), bad


def clean_products(raw, translation):
    tr = translation.select(F.col("product_category_name").alias("_cat_pt"),
                            F.col("product_category_name_english").alias("_cat_en"))
    df = (raw.withColumnRenamed("product_name_lenght", "product_name_length")
             .withColumnRenamed("product_description_lenght", "product_description_length")
             .withColumn("product_category_name",
                         F.coalesce(F.col("product_category_name"), F.lit("unknown")))
             .join(F.broadcast(tr), F.col("product_category_name") == F.col("_cat_pt"), "left")
             .withColumn("product_category_name_english",
                         F.coalesce(F.col("_cat_en"), F.col("product_category_name"))))
    for c in ["product_name_length", "product_description_length", "product_photos_qty",
              "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm"]:
        df = df.withColumn(c, to_int(c))
    good, bad = split_valid(df, [
        ("null_product_id", F.col("product_id").isNull()),
        ("negative_measurement",
         (F.col("product_weight_g") < 0) | (F.col("product_length_cm") < 0)
         | (F.col("product_height_cm") < 0) | (F.col("product_width_cm") < 0)),
    ])
    return good.dropDuplicates(["product_id"]), bad


def clean_geolocation(raw):
    df = (raw.withColumn("geolocation_zip_code_prefix",
                         F.lpad("geolocation_zip_code_prefix", 5, "0"))
             .withColumn("geolocation_lat", F.col("geolocation_lat").cast("double"))
             .withColumn("geolocation_lng", F.col("geolocation_lng").cast("double"))
             .withColumn("geolocation_city", F.lower("geolocation_city"))
             .withColumn("geolocation_state", F.upper("geolocation_state")))
    good, bad = split_valid(df, [
        ("null_zip", F.col("geolocation_zip_code_prefix").isNull()),
        ("bad_coordinates", F.col("geolocation_lat").isNull() | F.col("geolocation_lng").isNull()),
        ("outside_brazil", ~F.col("geolocation_lat").between(-34, 6)
                           | ~F.col("geolocation_lng").between(-74, -34)),
    ])
    business_cols = ["geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng",
                     "geolocation_city", "geolocation_state"]
    one_per_zip = (good.dropDuplicates(business_cols)
                   .groupBy("geolocation_zip_code_prefix")
                   .agg(F.round(F.avg("geolocation_lat"), 6).alias("geolocation_lat"),
                        F.round(F.avg("geolocation_lng"), 6).alias("geolocation_lng"),
                        F.min("geolocation_city").alias("geolocation_city"),
                        F.min("geolocation_state").alias("geolocation_state"),
                        F.count("*").alias("source_points"),
                        F.max("_ingest_date").alias("_ingest_date")))
    return one_per_zip, bad


def clean_orders(raw, customers):
    df = raw.withColumn("order_status", F.lower("order_status"))
    for c in ["order_purchase_timestamp", "order_approved_at", "order_delivered_carrier_date",
              "order_delivered_customer_date", "order_estimated_delivery_date"]:
        df = df.withColumn(c, to_ts(c))
    df = exists_in(df, "customer_id", customers, "customer_id", "_customer_ok")
    good, bad = split_valid(df, [
        ("null_order_id", F.col("order_id").isNull()),
        ("null_customer_id", F.col("customer_id").isNull()),
        ("bad_purchase_timestamp", F.col("order_purchase_timestamp").isNull()),
        ("invalid_status", F.col("order_status").isNull()
                           | ~F.col("order_status").isin(ORDER_STATUSES)),
        ("unknown_customer", ~F.col("_customer_ok")),
    ])
    return good.dropDuplicates(["order_id"]), bad


def clean_order_items(raw, orders, products, sellers):
    df = (raw.withColumn("order_item_id", to_int("order_item_id"))
             .withColumn("shipping_limit_date", to_ts("shipping_limit_date"))
             .withColumn("price", F.col("price").cast("decimal(12,2)"))
             .withColumn("freight_value", F.col("freight_value").cast("decimal(12,2)")))
    df = exists_in(df, "order_id", orders, "order_id", "_order_ok")
    df = exists_in(df, "product_id", products, "product_id", "_product_ok")
    df = exists_in(df, "seller_id", sellers, "seller_id", "_seller_ok")
    good, bad = split_valid(df, [
        ("null_key", F.col("order_id").isNull() | F.col("order_item_id").isNull()
                     | F.col("product_id").isNull() | F.col("seller_id").isNull()),
        ("bad_price", F.col("price").isNull() | (F.col("price") <= 0)),
        ("bad_freight", F.col("freight_value").isNull() | (F.col("freight_value") < 0)),
        ("unknown_order", ~F.col("_order_ok")),
        ("unknown_product", ~F.col("_product_ok")),
        ("unknown_seller", ~F.col("_seller_ok")),
    ])
    return good.dropDuplicates(["order_id", "order_item_id"]), bad


def clean_order_payments(raw, orders):
    df = (raw.withColumn("payment_sequential", to_int("payment_sequential"))
             .withColumn("payment_installments", to_int("payment_installments"))
             .withColumn("payment_type", F.lower("payment_type"))
             .withColumn("payment_value", F.col("payment_value").cast("decimal(12,2)")))
    df = exists_in(df, "order_id", orders, "order_id", "_order_ok")
    good, bad = split_valid(df, [
        ("null_key", F.col("order_id").isNull() | F.col("payment_sequential").isNull()),
        ("bad_payment_value", F.col("payment_value").isNull() | (F.col("payment_value") < 0)),
        ("unknown_order", ~F.col("_order_ok")),
    ])
    return good.dropDuplicates(["order_id", "payment_sequential"]), bad


def clean_order_reviews(raw, orders):
    df = (raw.withColumn("review_score", to_int("review_score"))
             .withColumn("review_creation_date", to_ts("review_creation_date"))
             .withColumn("review_answer_timestamp", to_ts("review_answer_timestamp")))
    df = exists_in(df, "order_id", orders, "order_id", "_order_ok")
    good, bad = split_valid(df, [
        ("null_key", F.col("review_id").isNull() | F.col("order_id").isNull()),
        ("invalid_score", F.col("review_score").isNull()
                          | ~F.col("review_score").between(1, 5)),
        ("unknown_order", ~F.col("_order_ok")),
    ])
    # Real key is (review_id, order_id); then keep only the latest review per order
    w = Window.partitionBy("order_id").orderBy(
        F.col("review_answer_timestamp").desc_nulls_last(), F.col("review_id"))
    good = (good.dropDuplicates(["review_id", "order_id"])
                .withColumn("_rn", F.row_number().over(w))
                .filter(F.col("_rn") == 1).drop("_rn"))
    return good, bad


# ----------------------------------------------------------------- main

def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--ingest-date", help="Bronze load date YYYY-MM-DD (default: latest)")
    args = parser.parse_args()

    spark = get_spark("bronze_to_silver")
    started = datetime.now(timezone.utc)
    ingest_date = args.ingest_date or latest_ingest_date(spark)
    print(f"\nProcessing bronze ingest_date={ingest_date}\n")

    tables = ["customers", "sellers", "products", "product_category_name_translation",
              "geolocation", "orders", "order_items", "order_payments", "order_reviews"]
    raw = {t: read_bronze(spark, t, ingest_date) for t in tables}

    # Add the live order batches (same columns, same rules)
    for t in LIVE_TABLES:
        live = read_live(spark, t, ingest_date)
        if live is not None:
            raw[t] = raw[t].unionByName(live, allowMissingColumns=True)
            print(f"  + live batches included for {t}")

    results = []

    def publish(name: str, good: DataFrame, bad: DataFrame) -> DataFrame:
        rows_in, rows_out, rows_bad = raw[name].count(), good.count(), bad.count()
        write_table(good, name)
        write_quarantine(bad, name)
        results.append({"table": name, "rows_in": rows_in, "rows_out": rows_out,
                        "quarantined": rows_bad,
                        "deduped_or_merged": rows_in - rows_out - rows_bad})
        print(f"{name:<15} in={rows_in:>9,}  out={rows_out:>9,}  "
              f"quarantined={rows_bad:>5,}  deduped/merged={rows_in - rows_out - rows_bad:>8,}")
        return good

    try:
        customers = publish("customers", *clean_customers(raw["customers"]))
        sellers = publish("sellers", *clean_sellers(raw["sellers"]))
        products = publish("products", *clean_products(
            raw["products"], raw["product_category_name_translation"]))
        publish("geolocation", *clean_geolocation(raw["geolocation"]))
        orders = publish("orders", *clean_orders(raw["orders"], customers))
        publish("order_items", *clean_order_items(raw["order_items"], orders, products, sellers))
        publish("order_payments", *clean_order_payments(raw["order_payments"], orders))
        publish("order_reviews", *clean_order_reviews(raw["order_reviews"], orders))
    finally:
        spark.stop()

    run = {"job": "bronze_to_silver", "ingest_date": ingest_date,
           "started_at": started.isoformat(),
           "finished_at": datetime.now(timezone.utc).isoformat(),
           "tables": results}
    Path("monitoring").mkdir(exist_ok=True)
    Path("monitoring/last_silver_run.json").write_text(json.dumps(run, indent=2), encoding="utf-8")
    print("\nSilver load complete. Summary saved to monitoring/last_silver_run.json")


if __name__ == "__main__":
    main()
