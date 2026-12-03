"""bronze DA price XML -> silver Delta via MERGE, ordered by source revision."""
import argparse, os
from datetime import datetime
from pyspark.sql import SparkSession, functions as F
from delta.tables import DeltaTable
from lib.config import spark_session, bronze_path, SILVER_PRICE

"""spark = (SparkSession.builder.appName("silver_price")
  .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
  .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
  .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
  .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
  .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
  .config("spark.hadoop.fs.s3a.path.style.access", "true")
  .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
  .getOrCreate()) """
  
  
spark = spark_session("silver_price")
p = argparse.ArgumentParser(); p.add_argument("--run-ts", required=True)
run_ts = datetime.fromisoformat(p.parse_args().run_ts)
src = f"{bronze_path('da_price', run_ts)}/"
target = SILVER_PRICE
#src = f"s3a://bronze/ieso/da_price/ingest_date={run_ts:%Y-%m-%d}/hour={run_ts:%H}/"


def path(tag):   # namespace-safe XPath
    return F.lit(f"//*[local-name()='{tag}']/text()")

# wholetext: one row per FILE (XML can't be split line by line)
raw = (spark.read.text(src, wholetext=True)
         .withColumn("source_file", F.col("_metadata.file_path")))

files = raw.select(
    F.to_date(F.xpath_string("value", path("DeliveryDate"))).alias("delivery_date"),
    F.xpath_int("value", path("DocRevision")).alias("doc_revision"),
    F.to_timestamp(F.xpath_string("value", path("CreatedAt"))).alias("source_created_at"),
    F.xpath("value", path("PricingHour")).alias("hours"),
    F.xpath("value", path("ZonalPrice")).alias("prices"),
    F.xpath("value", path("LossPriceCapped")).alias("losses"),
    F.xpath("value", path("CongestionPriceCapped")).alias("congestions"),
    "source_file")

# Data-quality gate: arrays must line up, or positional zipping is wrong
bad = files.filter("size(hours) <> 24 OR size(prices) <> size(hours) "
                   "OR size(losses) <> size(hours) OR size(congestions) <> size(hours)")
if bad.count():
    bad.select("source_file", F.size("hours"), F.size("prices")).show(truncate=False)
    raise ValueError("malformed price XML, failing the run")

df = (files.select("*", F.posexplode("hours").alias("i", "hour_str"))
  .select(
    "delivery_date",
    F.col("hour_str").cast("int").alias("delivery_hour"),
    F.element_at("prices", F.col("i") + 1).cast("decimal(10,2)").alias("zonal_price"),
    F.element_at("losses", F.col("i") + 1).cast("decimal(10,2)").alias("loss_price"),
    F.element_at("congestions", F.col("i") + 1).cast("decimal(10,2)").alias("congestion_price"),
    "doc_revision", "source_created_at", "source_file")
  .withColumn("interval_start",
      F.expr("timestamp(delivery_date) + make_interval(0,0,0,0,delivery_hour-1,0,0)"))
  .withColumnRenamed("interval_start", "interval_start_est")
  .withColumn("interval_start_utc", F.to_utc_timestamp("interval_start_est", "Etc/GMT+5"))
  .withColumn("ingest_ts", F.lit(run_ts).cast("timestamp"))
  .withColumn("row_hash", F.sha2(F.concat_ws("|",
      *[F.col(c).cast("string") for c in ["zonal_price", "loss_price", "congestion_price"]]), 256)))

if not DeltaTable.isDeltaTable(spark, target):
    df.write.format("delta").save(target)
else:
    (DeltaTable.forPath(spark, target).alias("t")
       .merge(df.alias("s"),
              "t.delivery_date = s.delivery_date AND t.delivery_hour = s.delivery_hour")
       .whenMatchedUpdateAll(condition="s.source_created_at >= t.source_created_at AND NOT (s.row_hash <=> t.row_hash)")
       .whenNotMatchedInsertAll()
       .execute())

out = spark.read.format("delta").load(target)
print("rows:", out.count())
out.orderBy("interval_start_est").show(5, truncate=False)
DeltaTable.forPath(spark, target).history().select("version", "operation").show()