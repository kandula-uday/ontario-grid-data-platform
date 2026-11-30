"""Rename interval_start -> interval_start_est in silver tables (idempotent)."""
import os
from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("migration_001")
  .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
  .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
  .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
  .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
  .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
  .config("spark.hadoop.fs.s3a.path.style.access", "true")
  .getOrCreate())

for path in ["s3a://silver/ieso/demand", "s3a://silver/ieso/da_price"]:
    t = f"delta.`{path}`"
    if "interval_start" not in spark.read.format("delta").load(path).columns:
        print(f"skip {path}: already migrated"); continue
    # Column mapping lets Delta rename by metadata only, with no data rewrite
    spark.sql(f"""ALTER TABLE {t} SET TBLPROPERTIES (
        'delta.columnMapping.mode' = 'name',
        'delta.minReaderVersion' = '2',
        'delta.minWriterVersion' = '5')""")
    spark.sql(f"ALTER TABLE {t} RENAME COLUMN interval_start TO interval_start_est")
    print(f"migrated {path}")