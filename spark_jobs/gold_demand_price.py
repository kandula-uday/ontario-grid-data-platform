"""silver demand + price -> gold hourly & daily tables (idempotent via replaceWhere)."""
import argparse, os
from datetime import datetime, timedelta
from pyspark.sql import SparkSession, functions as F
from delta.tables import DeltaTable
from lib.config import spark_session, SILVER_DEMAND, SILVER_PRICE, GOLD_ROOT

spark = spark_session("gold_demand_price")

p = argparse.ArgumentParser();
p.add_argument("--run-ts", required=True)
#p.add_argument("--target-root", default="s3a://gold/ieso")
p.add_argument("--target-root", default=GOLD_ROOT)
args = p.parse_args()
run_ts = datetime.fromisoformat(args.run_ts)
root = args.target_root
#datetime.fromisoformat(p.parse_args().run_ts)

# Window this run is responsible for: yesterday (revisions) .. tomorrow (DA prices)
start, end = run_ts.date() - timedelta(days=1), run_ts.date() + timedelta(days=1)
window = f"delivery_date BETWEEN '{start}' AND '{end}'"

d = spark.read.format("delta").load(SILVER_DEMAND).filter(window)
pr = spark.read.format("delta").load(SILVER_PRICE).filter(window)

hourly = (d.join(pr, ["delivery_date", "delivery_hour"], "inner")
  .select("delivery_date", "delivery_hour", d["interval_start_est"], d["interval_start_utc"],
          "ontario_demand_mw", "market_demand_mw",
          "zonal_price", "loss_price", "congestion_price",
          (F.col("ontario_demand_mw") * F.col("zonal_price"))
              .cast("decimal(14,2)").alias("energy_cost_cad")))

daily = (hourly.groupBy("delivery_date").agg(
    F.count("*").alias("hours_covered"),
    F.max("ontario_demand_mw").alias("peak_demand_mw"),
    F.max_by("delivery_hour", "ontario_demand_mw").alias("peak_hour"),
    F.avg("zonal_price").cast("decimal(10,2)").alias("avg_price"),
    (F.sum("energy_cost_cad") / F.sum("ontario_demand_mw"))
        .cast("decimal(10,2)").alias("demand_weighted_price"),
    F.sum("energy_cost_cad").alias("total_energy_cost_cad")))

daily = daily.withColumn("is_complete", F.col("hours_covered") == 24)

def overwrite_window(df, path):
    w = df.write.format("delta").mode("overwrite")
    if DeltaTable.isDeltaTable(spark, path):
        w = w.option("replaceWhere", window)   # only replace this run's dates
    w.save(path)


#overwrite_window(hourly, "s3a://gold/ieso/hourly_demand_price")
#overwrite_window(daily, "s3a://gold/ieso/daily_summary")

overwrite_window(hourly, f"{root}/hourly_demand_price")
overwrite_window(daily,  f"{root}/daily_summary")

spark.read.format("delta").load(f"{root}/daily_summary") \
     .orderBy("delivery_date").show(truncate=False)

#spark.read.format("delta").load("s3a://gold/ieso/daily_summary") \
#     .orderBy("delivery_date").show(truncate=False)