"""Lake locations + Spark session. Env vars decide MinIO vs AWS; code never changes."""
import os
from pyspark.sql import SparkSession

BRONZE = os.getenv("BRONZE_BUCKET", "bronze")
SILVER = os.getenv("SILVER_BUCKET", "silver")
GOLD = os.getenv("GOLD_BUCKET", "gold")

SILVER_DEMAND = f"s3a://{SILVER}/ieso/demand"
SILVER_PRICE = f"s3a://{SILVER}/ieso/da_price"
GOLD_ROOT = f"s3a://{GOLD}/ieso"
GOLD_STAGE = f"s3a://{GOLD}/_staging/ieso"
OPS_RUNS = f"s3a://{GOLD}/_ops/pipeline_runs"


def bronze_path(dataset, run_ts):
    return f"s3a://{BRONZE}/ieso/{dataset}/ingest_date={run_ts:%Y-%m-%d}/hour={run_ts:%H}"


def spark_session(app, conf=None):
    b = (SparkSession.builder.appName(app)
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog",
                 "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    endpoint = os.getenv("S3_ENDPOINT")
    if endpoint:
        b = (b.config("spark.hadoop.fs.s3a.endpoint", endpoint)
              .config("spark.hadoop.fs.s3a.path.style.access", "true"))
    key = os.getenv("S3_ACCESS_KEY") or os.getenv("MINIO_ROOT_USER")
    secret = os.getenv("S3_SECRET_KEY") or os.getenv("MINIO_ROOT_PASSWORD")
    if key and secret:   # no keys at all -> default AWS chain (IAM role on EMR)
        b = (b.config("spark.hadoop.fs.s3a.access.key", key)
              .config("spark.hadoop.fs.s3a.secret.key", secret))
    for k, v in (conf or {}).items():
        b = b.config(k, v)
    return b.getOrCreate()