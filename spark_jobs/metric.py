import os
from pyspark.sql import SparkSession, functions as F
from delta.tables import DeltaTable

spark = (SparkSession.builder.appName("metrics")
  .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
  .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
  .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
  .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
  .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
  .config("spark.hadoop.fs.s3a.path.style.access", "true")
  .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

TABLES = {"demand": "s3a://silver/ieso/demand", "da_price": "s3a://silver/ieso/da_price"}
KEY = ["delivery_date", "delivery_hour"]
M = F.col("operationMetrics")

for name, path in TABLES.items():
    df = spark.read.format("delta").load(path)
    print(f"\n################ {name} ################")

    print("1. FRESHNESS")
    df.agg(F.max("interval_start_utc").alias("latest_interval_utc"),
           F.max("ingest_ts").alias("latest_ingest"),
           ((F.unix_timestamp(F.current_timestamp())
             - F.unix_timestamp(F.max("interval_start_utc"))) / 3600).cast("int").alias("lag_hours")
    ).show(truncate=False)

    print("2+3. VOLUME / COMPLETENESS (last 7 days)")
    df.groupBy("delivery_date").agg(F.count("*").alias("rows"),
                                    F.countDistinct("delivery_hour").alias("hours")) \
      .orderBy(F.desc("delivery_date")).show(7)

    print("3. NULLS PER COLUMN")
    df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]).show(truncate=False)

    print("4. DUPLICATE KEYS:", df.groupBy(*KEY).count().filter("count > 1").count())

    print("8. STORAGE")
    spark.sql(f"DESCRIBE DETAIL delta.`{path}`").select("numFiles", "sizeInBytes").show()

    print("2+7. LAST RUNS (from the Delta log)")
    DeltaTable.forPath(spark, path).history(10).filter("operation = 'MERGE'").select(
        "version", "timestamp",
        M["numSourceRows"].alias("src"), M["numTargetRowsInserted"].alias("ins"),
        M["numTargetRowsUpdated"].alias("upd"), M["numTargetRowsCopied"].alias("copied"),
        M["numTargetFilesAdded"].alias("files_added"), M["executionTimeMs"].alias("ms")
    ).show(truncate=False)