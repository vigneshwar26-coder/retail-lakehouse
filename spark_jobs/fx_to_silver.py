"""Bronze -> Silver for FX rates.

Reads  s3a://bronze/fx_rates/ingest_date=<date>/rates.json  (raw API payload)
Writes s3a://silver/fx_rates  (Delta: one row per date + currency pair)

Run: python spark_jobs/fx_to_silver.py --ingest-date 2026-11-30
"""
import argparse
from datetime import date

from pyspark.sql import functions as F

from utils import get_spark


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--ingest-date", default=date.today().isoformat())
    d = p.parse_args().ingest_date

    spark = get_spark("fx_to_silver")
    try:
        raw = spark.read.option("multiLine", True).json(f"s3a://bronze/fx_rates/ingest_date={d}/")
        typed = raw.select(
            F.to_date("date").alias("rate_date"),
            F.upper("base").alias("base_currency"),
            F.upper("quote").alias("quote_currency"),
            F.col("rate").cast("double").alias("rate"),
        )
        valid = (F.col("rate_date").isNotNull() & F.col("base_currency").isNotNull()
                 & F.col("quote_currency").isNotNull() & (F.col("rate") > 0))
        good = (typed.filter(valid)
                     .dropDuplicates(["rate_date", "base_currency", "quote_currency"])
                     .withColumn("_ingest_date", F.lit(d).cast("date"))
                     .withColumn("_processed_at", F.current_timestamp()))

        rows_in, rows_out = raw.count(), good.count()
        rejected = typed.filter(~valid | F.col("rate").isNull()).count()
        if rows_out == 0:
            raise SystemExit("No valid FX rows - failing so Airflow retries")

        (good.write.format("delta").mode("overwrite")
             .option("overwriteSchema", "true").save("s3a://silver/fx_rates"))
        print(f"fx_rates  in={rows_in:,}  out={rows_out:,}  rejected={rejected:,}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
