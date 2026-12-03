"""Land raw IESO files in bronze. Idempotent: same run hour -> same S3 keys."""
import argparse, hashlib, os
from datetime import datetime, timedelta, timezone

import boto3, requests
from dotenv import load_dotenv

load_dotenv()
BASE = "https://reports-public.ieso.ca/public"
BUCKET = os.getenv("BRONZE_BUCKET", "bronze")

s3 = boto3.client(
    "s3",
    endpoint_url=os.getenv("S3_ENDPOINT") or None,
    aws_access_key_id=os.getenv("S3_ACCESS_KEY") or os.getenv("MINIO_ROOT_USER"),
    aws_secret_access_key=os.getenv("S3_SECRET_KEY") or os.getenv("MINIO_ROOT_PASSWORD"),
    region_name=os.getenv("AWS_REGION", "ca-central-1"),
)




def fetch(url):
    r = requests.get(url, timeout=30)
    if r.status_code == 404:
        return None                      # e.g. tomorrow's prices not published yet
    r.raise_for_status()
    return r.content

def land(dataset, filename, url, run_ts):
    body = fetch(url)
    if body is None:
        print(f"skip (404): {url}")
        return
    key = (f"ieso/{dataset}/ingest_date={run_ts:%Y-%m-%d}/"
           f"hour={run_ts:%H}/{filename}")
    s3.put_object(
        Bucket=BUCKET, Key=key, Body=body,
        Metadata={"source_url": url,
                  "ingested_at": datetime.now(timezone.utc).isoformat(),
                  "sha256": hashlib.sha256(body).hexdigest()},
    )
    print(f"landed s3://{BUCKET}/{key} ({len(body):,} bytes)")

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--run-ts", help="logical run time, e.g. 2026-11-29T17:00 (UTC)")
    a = p.parse_args()
    run_ts = (datetime.fromisoformat(a.run_ts) if a.run_ts
              else datetime.now(timezone.utc)).replace(minute=0, second=0, microsecond=0)

    #land("demand", "PUB_Demand.csv", f"{BASE}/Demand/PUB_Demand.csv", run_ts)
        # Demand: fetch every yearly file the run's window touches (Jan 1 also needs Dec 31)
    for y in sorted({(run_ts - timedelta(days=1)).year, run_ts.year}):
        f = f"PUB_Demand_{y}.csv"
        land("demand", f, f"{BASE}/Demand/{f}", run_ts)

    for d in (run_ts.date(), run_ts.date() + timedelta(days=1)):
        f = f"PUB_DAHourlyOntarioZonalPrice_{d:%Y%m%d}.xml"
        land("da_price", f, f"{BASE}/DAHourlyOntarioZonalPrice/{f}", run_ts)

if __name__ == "__main__":
    main()