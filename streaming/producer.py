"""Replay IESO hourly demand as Kafka events: a simulated real-time feed."""
import argparse
import csv
import json
import random
import time
from datetime import datetime, timedelta, timezone

import requests
from confluent_kafka import Producer

URL = "https://reports-public.ieso.ca/public/Demand/PUB_Demand.csv"


def load_rows():
    text = requests.get(URL, timeout=30).text
    lines = [ln for ln in text.splitlines() if ln and not ln.startswith("\\")]
    return [r for r in csv.DictReader(lines) if r.get("Ontario Demand")]


def to_event(r):
    d, h = r["Date"], int(r["Hour"])
    start_utc = (datetime.fromisoformat(d) + timedelta(hours=h - 1 + 5)).replace(tzinfo=timezone.utc)
    return {
        "event_id": f"demand-{d}-{h:02d}",       # deterministic -> duplicates are detectable
        "delivery_date": d,
        "delivery_hour": h,
        "market_demand_mw": int(r["Market Demand"]),
        "ontario_demand_mw": int(r["Ontario Demand"]),
        "event_ts": start_utc.isoformat(),        # EVENT time: when it happened
        "produced_at": datetime.now(timezone.utc).isoformat(),  # PROCESSING side
    }


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--bootstrap", default="localhost:9092")
    a.add_argument("--topic", default="ieso.demand.v1")
    a.add_argument("--hours", type=int, default=48)
    a.add_argument("--rate", type=float, default=2.0, help="events per second")
    a.add_argument("--dup-pct", type=float, default=10.0)
    a.add_argument("--late", action="store_true", help="finish with one event 3 days old")
    args = a.parse_args()

    p = Producer({"bootstrap.servers": args.bootstrap, "acks": "all", "enable.idempotence": True})
    sent = 0

    def send(e):
        nonlocal sent
        p.produce(args.topic, key=e["event_id"], value=json.dumps(e))
        p.poll(0)
        sent += 1

    rows = load_rows()
    for r in rows[-args.hours:]:
        e = to_event(r)
        send(e)
        if random.random() < args.dup_pct / 100:
            send(e)                                 # simulated upstream duplicate
        time.sleep(1 / args.rate)
    if args.late:
        send(to_event(rows[-args.hours - 72]))     # an event from ~3 days ago
    p.flush()
    print(f"sent {sent} messages to {args.topic}")


if __name__ == "__main__":
    main()