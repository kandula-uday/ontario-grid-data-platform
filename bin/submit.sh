#!/usr/bin/env bash
# usage: bin/submit.sh silver_price.py --run-ts 2026-11-29T17:00
job=$1; shift
docker exec -it volta-spark /opt/spark/bin/spark-submit \
  --packages io.delta:delta-spark_2.12:3.3.2,org.apache.hadoop:hadoop-aws:3.3.4 \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  "/opt/jobs/$job" "$@"