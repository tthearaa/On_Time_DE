"""Kafka producer: sends every order placed on or after 2018-07-01 to the topic olist.orders.

This plays the role of the shop's order system. Orders are sent in the order they were placed,
one JSON message per order, with the order_id as the message key.

    python src/kafka_producer.py        (needs Kafka; inside Docker it is reached at kafka:9092)
"""
import json
import os
import pathlib
import sys

import pandas as pd
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

ROOT = pathlib.Path(__file__).resolve().parents[1]
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "olist.orders"
CUT = "2018-07-01"

# create the topic the first time (one partition keeps the orders in sequence)
admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
if TOPIC not in admin.list_topics(timeout=30).topics:
    for future in admin.create_topics([NewTopic(TOPIC, num_partitions=1, replication_factor=1)]).values():
        future.result(timeout=30)
    print("created topic", TOPIC)

orders = pd.read_csv(ROOT / "raw/olist_orders_dataset.csv", dtype=str, encoding="utf-8-sig")
new = orders[orders.order_purchase_timestamp >= CUT].sort_values("order_purchase_timestamp")

result = {"delivered": 0, "failed": 0}


def on_delivery(error, message):
    """Called by Kafka once per message, to confirm it arrived or report why not."""
    result["failed" if error else "delivered"] += 1


producer = Producer({"bootstrap.servers": BOOTSTRAP})
for row in new.to_dict("records"):
    row = {column: (None if pd.isna(value) else value) for column, value in row.items()}
    producer.produce(TOPIC, key=row["order_id"], value=json.dumps(row), on_delivery=on_delivery)
    producer.poll(0)          # lets the producer run the delivery callbacks
producer.flush(60)            # wait until everything is really sent

print(f"sent {len(new)} orders to {TOPIC}: {result}")
if result["failed"] or result["delivered"] != len(new):
    sys.exit("KAFKA PRODUCER FAILED: not every order was delivered")
