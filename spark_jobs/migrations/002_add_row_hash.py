"""002: add row_hash to silver tables and backfill it. Safe to rerun."""
import os
from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("migration_002")
  .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
  .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
  .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
  .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
  .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
  .config("spark.hadoop.fs.s3a.path.style.access", "true")
  .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

TABLES = {
    "s3a://silver/ieso/demand":   ["market_demand_mw", "ontario_demand_mw"],
    "s3a://silver/ieso/da_price": ["zonal_price", "loss_price", "congestion_price"],
}

for path, cols in TABLES.items():
    t = f"delta.`{path}`"
    if "row_hash" not in spark.read.format("delta").load(path).columns:
        spark.sql(f"ALTER TABLE {t} ADD COLUMNS (row_hash STRING)")
        print("added row_hash:", path)
    # must match the job's expression exactly
    expr = "sha2(concat_ws('|', " + ", ".join(f"cast({c} as string)" for c in cols) + "), 256)"
    spark.sql(f"UPDATE {t} SET row_hash = {expr} WHERE row_hash IS NULL")
    nulls = spark.read.format("delta").load(path).filter("row_hash IS NULL").count()
    print(path, "-> null hashes:", nulls)