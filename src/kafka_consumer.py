"""Kafka consumer: reads the topic olist.orders and writes one Parquet file per purchase day
into landing/orders/, the same place 01_ingest.py puts the file replay.

Safe to re-run: it always reads the whole topic from the start and keeps one row per order_id,
so sending the same orders twice does not create duplicates.

    python src/kafka_consumer.py        (run 01_ingest.py --skip-stream and kafka_producer.py first)
"""
import datetime as dt
import json
import os
import pathlib
import sys

import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parents[1]
LAND, OUT = ROOT / "landing", ROOT / "out"
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "olist.orders"


def read_topic():
    """Read every message currently in the topic. Returns {order_id: order} and the message count."""
    from confluent_kafka import Consumer, KafkaException, TopicPartition

    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "olist-landing", "enable.auto.commit": False})
    first, end = consumer.get_watermark_offsets(TopicPartition(TOPIC, 0), timeout=30)
    if end == first:
        sys.exit(f"KAFKA CONSUMER FAILED: topic {TOPIC} is empty, run kafka_producer.py first")
    consumer.assign([TopicPartition(TOPIC, 0, first)])       # start from the first message

    orders, messages = {}, 0
    while True:
        message = consumer.poll(30)
        if message is None:
            sys.exit("KAFKA CONSUMER FAILED: no message for 30 seconds")
        if message.error():
            raise KafkaException(message.error())
        order = json.loads(message.value())
        orders[order["order_id"]] = order                     # a repeated order replaces the earlier copy
        messages += 1
        if message.offset() >= end - 1:                       # reached the last message that existed at start
            break
    consumer.close()
    return orders, messages


def write_microbatches(orders):
    """Write the orders as landing/orders/stream_<day>.parquet. Returns the number of files."""
    batch = pd.read_parquet(LAND / "orders/batch.parquet")    # written by 01_ingest.py; gives the column layout
    for old in (LAND / "orders").glob("stream_*.parquet"):
        old.unlink()

    new = pd.DataFrame(list(orders.values()))
    new["ingested_at"] = dt.datetime.now().isoformat(timespec="seconds")
    new["source_file"] = f"kafka:{TOPIC}"
    new = new[batch.columns].astype(batch.dtypes.to_dict())   # same columns and types as the batch file
    new = new.sort_values("order_purchase_timestamp")

    days = 0
    for day, day_orders in new.groupby(new.order_purchase_timestamp.str[:10]):
        day_orders.to_parquet(LAND / f"orders/stream_{day}.parquet", index=False)
        days += 1
    return days


if __name__ == "__main__":
    orders, messages = read_topic()
    days = write_microbatches(orders)

    log_file = OUT / "ingest_log.json"
    log = json.load(open(log_file)) if log_file.exists() else {}
    log.update(stream_source="kafka", kafka_messages_read=messages, orders_stream=len(orders), stream_microbatches=days)
    json.dump(log, open(log_file, "w"), indent=1)
    print(f"read {messages} messages, {len(orders)} unique orders, wrote {days} daily files")
