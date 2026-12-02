"""Pure transforms: DataFrame in, DataFrame out. No S3, no Delta, so unit-testable."""
from pyspark.sql import DataFrame, functions as F

DEMAND_VALUE_COLS = ["market_demand_mw", "ontario_demand_mw"]
KEYS = ["delivery_date", "delivery_hour"]

def row_hash(cols):
    return F.sha2(F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("<null>"))
                                    for c in cols]), 256)

def add_intervals(df: DataFrame) -> DataFrame:
    # IESO hour-ending: hour 1 = 00:00-01:00 EST; EST is UTC-5 all year
    return (df.withColumn("interval_start_est",
                F.expr("timestamp(delivery_date) + make_interval(0,0,0,0,delivery_hour-1,0,0)"))
              .withColumn("interval_start_utc",
                F.to_utc_timestamp("interval_start_est", "Etc/GMT+5")))

def transform_demand(raw: DataFrame, passthrough=()) -> DataFrame:
    df = raw.select(
        F.to_date("Date").alias("delivery_date"),
        F.col("Hour").cast("int").alias("delivery_hour"),
        F.col("Market Demand").cast("int").alias("market_demand_mw"),
        F.col("Ontario Demand").cast("int").alias("ontario_demand_mw"),
        *passthrough)
    return add_intervals(df).withColumn("row_hash", row_hash(DEMAND_VALUE_COLS))

def count_bad_demand(df: DataFrame) -> int:
    return df.filter("delivery_hour NOT BETWEEN 1 AND 24 OR ontario_demand_mw IS NULL").count()

def changed_rows(src: DataFrame, tgt: DataFrame, keys=KEYS) -> DataFrame:
    return src.join(tgt.select(*keys, "row_hash"), keys + ["row_hash"], "left_anti")