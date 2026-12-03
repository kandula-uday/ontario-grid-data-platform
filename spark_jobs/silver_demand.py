"""bronze demand CSV -> silver Delta table via idempotent MERGE."""
import argparse, os
from datetime import datetime
from pyspark.sql import SparkSession, functions as F
from delta.tables import DeltaTable
from lib.transforms import transform_demand, count_bad_demand, changed_rows
from lib.config import spark_session, bronze_path, SILVER_DEMAND

"""spark = (SparkSession.builder.appName("silver_demand")
  .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
  .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
  .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
  .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
  .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
  .config("spark.hadoop.fs.s3a.path.style.access", "true")
  .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
  .getOrCreate()) """

spark = spark_session("silver_demand", {"spark.databricks.delta.schema.autoMerge.enabled": "true"})


p = argparse.ArgumentParser(); 
p.add_argument("--run-ts", required=True)
run_ts = datetime.fromisoformat(p.parse_args().run_ts)

#src = f"s3a://bronze/ieso/demand/ingest_date={run_ts:%Y-%m-%d}/hour={run_ts:%H}/PUB_Demand_*.csv"
src = f"{bronze_path('demand', run_ts)}/PUB_Demand_*.csv"
target = SILVER_DEMAND


raw = spark.read.option("header", True).option("comment", "\\").csv(src)

raw = raw.withColumn("source_file", F.col("_metadata.file_path"))
df = (transform_demand(raw, passthrough=["source_file"])
      .withColumn("ingest_ts", F.lit(run_ts).cast("timestamp")))

bad = count_bad_demand(df)
if bad:
    raise ValueError(f"{bad} bad rows in {src}, failing the run")

if not DeltaTable.isDeltaTable(spark, target):
    df.write.format("delta").save(target)
else:
    changed = changed_rows(df, spark.read.format("delta").load(target))
    n = changed.count()
    print("changed or new rows:", n)
    if n > 0:
        (DeltaTable.forPath(spark, target).alias("t")
           .merge(changed.alias("s"),
                  "t.delivery_date = s.delivery_date AND t.delivery_hour = s.delivery_hour")
           .whenMatchedUpdateAll(condition="s.ingest_ts >= t.ingest_ts")
           .whenNotMatchedInsertAll()
           .execute())

""" df = (raw.select(
        F.to_date("Date").alias("delivery_date"),
        F.col("Hour").cast("int").alias("delivery_hour"),
        F.col("Market Demand").cast("int").alias("market_demand_mw"),
        F.col("Ontario Demand").cast("int").alias("ontario_demand_mw"))
      # IESO hour 1 = 00:00-01:00, so start = date + (hour - 1)
      .withColumn("interval_start",
          F.expr("timestamp(delivery_date) + make_interval(0,0,0,0,delivery_hour-1,0,0)"))
      .withColumnRenamed("interval_start", "interval_start_est")
      .withColumn("interval_start_utc", F.to_utc_timestamp("interval_start_est", "Etc/GMT+5"))
      .withColumn("ingest_ts", F.lit(run_ts).cast("timestamp"))
      .withColumn("source_file", F.col("_metadata.file_path"))
      .withColumn("row_hash", F.sha2(F.concat_ws("|",
          *[F.col(c).cast("string") for c in ["market_demand_mw", "ontario_demand_mw"]]), 256)))

bad = df.filter("delivery_hour NOT BETWEEN 1 AND 24 OR ontario_demand_mw IS NULL").count() """
""" if bad:
    raise ValueError(f"{bad} bad rows in {src}, failing the run")

if not DeltaTable.isDeltaTable(spark, target):
    df.write.format("delta").save(target)
else:
    tgt = spark.read.format("delta").load(target).select("delivery_date", "delivery_hour", "row_hash")
    changed = df.join(tgt, ["delivery_date", "delivery_hour", "row_hash"], "left_anti")
    n = changed.count()
    print("changed or new rows:", n)
    if n > 0:
        (DeltaTable.forPath(spark, target).alias("t")
           .merge(changed.alias("s"),
                  "t.delivery_date = s.delivery_date AND t.delivery_hour = s.delivery_hour")
           .whenMatchedUpdateAll(condition="s.ingest_ts >= t.ingest_ts")
           .whenNotMatchedInsertAll()
           .execute()) 
        (DeltaTable.forPath(spark, target).alias("t")
       .merge(df.alias("s"),
              "t.delivery_date = s.delivery_date AND t.delivery_hour = s.delivery_hour")
       .whenMatchedUpdateAll(condition="s.ingest_ts >= t.ingest_ts AND NOT (s.row_hash <=> t.row_hash)")
       .whenNotMatchedInsertAll()
       .execute()) """

out = spark.read.format("delta").load(target)
print("rows:", out.count())
out.orderBy(F.desc("interval_start_utc")).show(5, truncate=False)
DeltaTable.forPath(spark, target).history().select("version", "operation").show()