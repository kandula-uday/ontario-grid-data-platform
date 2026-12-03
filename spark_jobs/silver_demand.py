"""bronze demand CSV -> silver Delta table via idempotent MERGE (instrumented)."""
import argparse
from datetime import datetime

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from lib.config import spark_session, bronze_path, SILVER_DEMAND, OPS_RUNS
from lib.obs import get_logger, stage, write_run_record
from lib.transforms import transform_demand, count_bad_demand, changed_rows

p = argparse.ArgumentParser()
p.add_argument("--run-ts", required=True)
run_ts = datetime.fromisoformat(p.parse_args().run_ts)

log = get_logger("silver_demand", run_ts)
spark = spark_session("silver_demand", {"spark.databricks.delta.schema.autoMerge.enabled": "true"})
spark.sparkContext.setLogLevel("WARN")

src = f"{bronze_path('demand', run_ts)}/PUB_Demand_*.csv"
target = SILVER_DEMAND
summary = {"source": src, "target": target}
status = "failed"

try:
    with stage(log, "read_bronze", source=src) as m:
        raw = (spark.read.option("header", True).option("comment", "\\").csv(src)
               .withColumn("source_file", F.col("_metadata.file_path")))
        m["files"] = len(raw.inputFiles())
        m["rows_in"] = summary["rows_in"] = raw.count()

    df = (transform_demand(raw, passthrough=["source_file"])
          .withColumn("ingest_ts", F.lit(run_ts).cast("timestamp")))

    with stage(log, "validate") as m:
        m["rows_rejected"] = summary["rows_rejected"] = count_bad_demand(df)
        if m["rows_rejected"]:
            raise ValueError(f"{m['rows_rejected']} bad rows in {src}")

    with stage(log, "write_silver", target=target) as m:
        if not DeltaTable.isDeltaTable(spark, target):
            df.write.format("delta").save(target)
            m["mode"] = "create"
        else:
            changed = changed_rows(df, spark.read.format("delta").load(target))
            m["rows_changed"] = changed.count()
            if m["rows_changed"] == 0:
                m["mode"] = "noop"
            else:
                m["mode"] = "merge"
                (DeltaTable.forPath(spark, target).alias("t")
                   .merge(changed.alias("s"),
                          "t.delivery_date = s.delivery_date AND t.delivery_hour = s.delivery_hour")
                   .whenMatchedUpdateAll(condition="s.ingest_ts >= t.ingest_ts")
                   .whenNotMatchedInsertAll()
                   .execute())
                om = DeltaTable.forPath(spark, target).history(1).first()["operationMetrics"]
                m["rows_inserted"] = int(om.get("numTargetRowsInserted", 0))
                m["rows_updated"] = int(om.get("numTargetRowsUpdated", 0))
                m["files_added"] = int(om.get("numTargetFilesAdded", 0))
        summary.update(m)
    status = "success"
finally:
    write_run_record(spark, log, OPS_RUNS, status, summary)