#!/usr/bin/env python3
import json
import time
import argparse
import pandas as pd
from confluent_kafka import Producer

parser = argparse.ArgumentParser()
parser.add_argument("--csv", required=True, help="path to trades_data.csv")
parser.add_argument("--brokers", default="localhost:19092", help="bootstrap brokers")
parser.add_argument("--topic", default="trade-data")
parser.add_argument("--key-field", default="token")
args = parser.parse_args()

p = Producer({"bootstrap.servers": args.brokers})

def delivery_report(err, msg):
    if err:
        print("Delivery failed for record {}: {}".format(msg.key(), err))
    else:
        print("Delivered {} to {} [{}]".format(msg.key(), msg.topic(), msg.partition()))

df = pd.read_csv(args.csv)
# Expect columns: timestamp,token,price,volume  (adjust if different)
for idx, row in df.iterrows():
    payload = {
        "timestamp": str(row.get("timestamp")),  # keep as string or ISO format
        "token": row.get("token"),
        "price": float(row.get("price")),
        "volume": float(row.get("volume", 0))
    }
    key = str(row.get(args.key_field)).encode("utf-8")
    p.produce(args.topic, key=key, value=json.dumps(payload).encode("utf-8"), callback=delivery_report)
    p.poll(0)  # serve delivery callbacks
    # throttle optionally for demo; remove or adjust for production
    # time.sleep(0.01)

p.flush()
print("Done producing")
