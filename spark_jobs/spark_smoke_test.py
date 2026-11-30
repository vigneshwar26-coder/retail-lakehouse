"""Check that Spark + Delta + MinIO work together before writing the real job."""
from utils import get_spark

spark = get_spark("smoke_test")
print("Spark version:", spark.version)

orders = spark.read.option("header", True).csv("s3a://bronze/olist/orders/")
print("Bronze orders rows:", orders.count())

test_path = "s3a://silver/_smoke_test"
spark.range(5).write.format("delta").mode("overwrite").save(test_path)
print("Delta read-back rows:", spark.read.format("delta").load(test_path).count())

spark.stop()
print("SMOKE TEST PASSED")
