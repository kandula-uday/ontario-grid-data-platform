"""Data quality gate: fails the DAG run if silver/gold break expectations."""
import argparse, os
from datetime import datetime
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.appName("quality_check")
  .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
  .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
  .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT"])
  .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
  .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
  .config("spark.hadoop.fs.s3a.path.style.access", "true")
  .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

p = argparse.ArgumentParser(); 
p.add_argument("--run-ts", required=True)
p.add_argument("--gold-root", default="s3a://gold/ieso")
args = p.parse_args()
run_ts = datetime.fromisoformat(p.parse_args().run_ts)
run_date = run_ts.date()

demand = spark.read.format("delta").load("s3a://silver/ieso/demand")
price  = spark.read.format("delta").load("s3a://silver/ieso/da_price")
hourly = spark.read.format("delta").load(f"{args.gold_root}/hourly_demand_price")
daily  = spark.read.format("delta").load(f"{args.gold_root}/daily_summary")

KEY = ["delivery_date", "delivery_hour"]
results = []
def check(name, observed, ok):
    results.append((name, str(observed), bool(ok)))

# 1. FRESHNESS: measured against the run's logical time, so backfills don't false-alarm
MAX_LAG_H = 30
latest = demand.agg(F.max("interval_start_utc")).first()[0]
lag_h = (run_ts - latest).total_seconds() / 3600
check("demand freshness: lag <= 30h", f"{lag_h:.1f}h", lag_h <= MAX_LAG_H)
max_price_date = price.agg(F.max("delivery_date")).first()[0]
check("price freshness: covers run date", max_price_date, max_price_date >= run_date)

# 2. UNIQUENESS
for name, df in [("demand", demand), ("price", price)]:
    d = df.groupBy(*KEY).count().filter("count > 1").count()
    check(f"{name}: duplicate keys = 0", d, d == 0)

# 3. COMPLETENESS: the latest demand day is allowed to be partial
hours = lambda df: df.groupBy("delivery_date").agg(F.countDistinct("delivery_hour").alias("h"))
bad = hours(price).filter("h != 24").count()
check("price: every day has 24 hours", bad, bad == 0)
max_d = demand.agg(F.max("delivery_date")).first()[0]
bad = hours(demand.filter(F.col("delivery_date") < F.lit(max_d))).filter("h != 24").count()
check("demand: every closed day has 24 hours", bad, bad == 0)

# 4. VALIDITY: physical and market sanity ranges
bad = demand.filter(~F.col("ontario_demand_mw").between(8000, 30000)).count()
check("demand within 8k-30k MW", bad, bad == 0)
bad = price.filter(~F.col("zonal_price").between(-500, 3000)).count()
check("price within -500..3000 $/MWh", bad, bad == 0)

# 5. RECONCILIATION: gold daily must equal the sum of gold hourly
recon = (hourly.groupBy(F.to_date("interval_start_est").alias("delivery_date"))
           .agg(F.sum("energy_cost_cad").alias("h_total"), F.count("*").alias("h_rows"))
         .join(daily, "delivery_date")
         .filter((F.abs(F.col("h_total") - F.col("total_energy_cost_cad")) > 0.01)
                 | (F.col("h_rows") != F.col("hours_covered"))))
n = recon.count()
check("gold daily == sum(gold hourly)", n, n == 0)

print(f"\n=== DATA QUALITY REPORT  run_ts={run_ts} ===")
for name, obs, ok in results:
    print(f"{'PASS' if ok else 'FAIL'}  {name:42s} observed={obs}")
failed = [r for r in results if not r[2]]
if failed:
    raise SystemExit(f"{len(failed)} data quality check(s) failed")
print("all checks passed")