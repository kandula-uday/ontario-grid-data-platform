import os, sys
from pyspark.sql import SparkSession
spark = (SparkSession.builder.appName("peek")
  .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
  .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
  .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
  .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
  .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
  .config("spark.hadoop.fs.s3a.path.style.access", "true")
  .getOrCreate())
spark.sparkContext.setLogLevel("WARN")
for t in sys.argv[1:]:
    p = f"s3a://{t}"
    print(f"\n===== {p} =====")
    spark.read.format("delta").load(p).show(10, truncate=False)
    spark.sql(f"DESCRIBE HISTORY delta.`{p}`") \
         .select("version", "timestamp", "operation", "operationMetrics") \
         .show(5, truncate=False)