"""Publish audited gold: copy the run's window from staging into prod atomically."""
import argparse, os
from datetime import datetime, timedelta
from pyspark.sql import SparkSession
from delta.tables import DeltaTable
from lib.config import spark_session, GOLD_STAGE, GOLD_ROOT

spark = spark_session("publish_gold")

spark.sparkContext.setLogLevel("WARN")
p = argparse.ArgumentParser(); p.add_argument("--run-ts", required=True)
run_date = datetime.fromisoformat(p.parse_args().run_ts).date()
lo, hi = run_date - timedelta(days=1), run_date + timedelta(days=1)
window = f"delivery_date BETWEEN '{lo}' AND '{hi}'"   # same window as the gold job

for t in ["hourly_demand_price", "daily_summary"]:
    src =  spark.read.format("delta").load(f"{GOLD_STAGE}/{t}").filter(window) #spark.read.format("delta").load(f"s3a://gold/_staging/ieso/{t}").filter(window)
    dst =  f"{GOLD_ROOT}/{t}" #f"s3a://gold/ieso/{t}"
    w = src.write.format("delta").mode("overwrite").option("mergeSchema", "true")
    if DeltaTable.isDeltaTable(spark, dst):
        w = w.option("replaceWhere", window)
    w.save(dst)
    print(f"published {t}: {src.count()} rows for {lo}..{hi}")