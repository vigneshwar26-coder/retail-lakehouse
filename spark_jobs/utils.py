"""Shared Spark helper: builds a Spark session that reads/writes Delta tables in MinIO (S3A)."""
import os
import sys

from delta import configure_spark_with_delta_pip
from dotenv import load_dotenv
from pyspark.sql import SparkSession

load_dotenv()

# Windows fix: make Spark start its Python workers with this same venv Python
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

# Must match the Hadoop version bundled inside Spark 3.5 (Hadoop 3.3.4)
HADOOP_AWS = "org.apache.hadoop:hadoop-aws:3.3.4"


def get_spark(app_name: str) -> SparkSession:
    endpoint = os.getenv("MINIO_ENDPOINT", "localhost:9000")
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        # NEW: talk to ourselves on 127.0.0.1 (avoids hangs with VPN / Wi-Fi hostnames)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        # Delta Lake support
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # S3A = Hadoop's S3 connector, pointed at MinIO instead of AWS
        .config("spark.hadoop.fs.s3a.endpoint", f"http://{endpoint}")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        # Small-laptop tuning
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "4g"))
        # Keep timestamps exactly as in the source (no shift to IST)
        .config("spark.sql.session.timeZone", "UTC")
    )
    spark = configure_spark_with_delta_pip(builder, extra_packages=[HADOOP_AWS]).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
