"""Kafka ieso.demand.v1 -> Delta, exactly-once: parse, watermark, dedup."""
import os

from pyspark.sql import functions as F
from pyspark.sql import types as T

from lib.config import spark_session, SILVER
from lib.obs import get_logger, event

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:19092")   # Docker-network listener
TOPIC = "ieso.demand.v1"
EVENTS = f"s3a://{SILVER}/stream/demand_events"
CKPT = f"s3a://{SILVER}/_checkpoints/demand_events"

SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("delivery_date", T.StringType()),
    T.StructField("delivery_hour", T.IntegerType()),
    T.StructField("market_demand_mw", T.IntegerType()),
    T.StructField("ontario_demand_mw", T.IntegerType()),
    T.StructField("event_ts", T.StringType()),
    T.StructField("produced_at", T.StringType()),
])

log = get_logger("stream_demand")
spark = spark_session("stream_demand")
spark.sparkContext.setLogLevel("WARN")

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", BOOTSTRAP)
       .option("subscribe", TOPIC)
       .option("startingOffsets", "earliest")     # only used on the very first start
       .option("maxOffsetsPerTrigger", 1000)      # backpressure: cap per micro-batch
       .load())

events = (raw
          .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"),
                  "partition", "offset", F.col("timestamp").alias("kafka_ts"))
          .select("e.*", "partition", "offset", "kafka_ts")
          .filter("event_id IS NOT NULL")          # unparseable JSON dropped (DLQ = later upgrade)
          .withColumn("event_ts", F.to_timestamp("event_ts"))
          .withColumn("ingested_at", F.current_timestamp()))

deduped = (events
           .withWatermark("event_ts", "2 hours")            # accept events up to 2h late
           .dropDuplicatesWithinWatermark(["event_id"]))    # same event_id twice -> keep one


def write_batch(df, batch_id):
    rows = df.count()
    (df.write.format("delta").mode("append")
       .option("txnAppId", "stream_demand")    # Delta remembers (appId, version) it committed...
       .option("txnVersion", batch_id)         # ...so a replayed batch after a crash is skipped
       .save(EVENTS))
    event(log, "batch_committed", batch_id=batch_id, rows=rows)


query = (deduped.writeStream
         .foreachBatch(write_batch)
         .option("checkpointLocation", CKPT)        # Kafka offsets + dedup state live here
         .trigger(processingTime="30 seconds")
         .start())
event(log, "stream_started", topic=TOPIC, sink=EVENTS)
query.awaitTermination()