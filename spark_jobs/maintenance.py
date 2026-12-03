"""Weekly Delta maintenance: OPTIMIZE (compact small files) + VACUUM (delete unreferenced files)."""
import argparse
from datetime import datetime

from lib.config import spark_session, SILVER_DEMAND, SILVER_PRICE, GOLD_ROOT, OPS_RUNS
from lib.obs import get_logger, stage, write_run_record

RETAIN_HOURS = 168          # 7 days of time travel kept
TABLES = {
    "silver_demand": SILVER_DEMAND,
    "silver_price": SILVER_PRICE,
    "gold_hourly": f"{GOLD_ROOT}/hourly_demand_price",
    "gold_daily": f"{GOLD_ROOT}/daily_summary",
    "ops_pipeline_runs": OPS_RUNS,
}

p = argparse.ArgumentParser()
p.add_argument("--run-ts", required=True)
run_ts = datetime.fromisoformat(p.parse_args().run_ts)

log = get_logger("maintenance", run_ts)
spark = spark_session("maintenance")
spark.sparkContext.setLogLevel("WARN")


def detail(path):
    d = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first()
    return d["numFiles"], d["sizeInBytes"]


summary, status = {}, "failed"
try:
    for name, path in TABLES.items():
        with stage(log, "maintain", table=name) as m:
            m["files_before"], m["bytes_before"] = detail(path)

            om = spark.sql(f"OPTIMIZE delta.`{path}`").first()["metrics"]
            m["files_compacted"] = om["numFilesRemoved"]
            m["files_written"] = om["numFilesAdded"]

            m["files_vacuumable"] = spark.sql(
                f"VACUUM delta.`{path}` RETAIN {RETAIN_HOURS} HOURS DRY RUN").count()
            spark.sql(f"VACUUM delta.`{path}` RETAIN {RETAIN_HOURS} HOURS")

            m["files_after"], m["bytes_after"] = detail(path)
        summary[name] = m
    status = "success"
finally:
    write_run_record(spark, log, OPS_RUNS, status, summary)