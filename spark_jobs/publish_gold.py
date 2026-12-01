"""Publish audited gold: copy the run's window from staging into prod atomically."""
import argparse, os
from datetime import datetime, timedelta
from pyspark.sql import SparkSession
from delta.tables import DeltaTable

spark = (SparkSession.builder.appName("publish_gold")
  .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
  .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
  .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
  .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
  .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
  .config("spark.hadoop.fs.s3a.path.style.access", "true")
  .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

p = argparse.ArgumentParser(); p.add_argument("--run-ts", required=True)
run_date = datetime.fromisoformat(p.parse_args().run_ts).date()
lo, hi = run_date - timedelta(days=1), run_date + timedelta(days=1)
window = f"delivery_date BETWEEN '{lo}' AND '{hi}'"   # same window as the gold job

for t in ["hourly_demand_price", "daily_summary"]:
    src = spark.read.format("delta").load(f"s3a://gold/_staging/ieso/{t}").filter(window)
    dst = f"s3a://gold/ieso/{t}"
    w = src.write.format("delta").mode("overwrite").option("mergeSchema", "true")
    if DeltaTable.isDeltaTable(spark, dst):
        w = w.option("replaceWhere", window)
    w.save(dst)
    print(f"published {t}: {src.count()} rows for {lo}..{hi}")