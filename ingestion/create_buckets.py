"""Create the medallion buckets. Safe to run many times."""
from minio_client import get_client

BUCKETS = ["bronze", "silver", "gold"]

client = get_client()
for bucket in BUCKETS:
    if client.bucket_exists(bucket):
        print(f"exists:  {bucket}")
    else:
        client.make_bucket(bucket)
        print(f"created: {bucket}")
