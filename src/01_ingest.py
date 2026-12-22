"""Batch ingest: the 9 Olist CSV files -> Parquet landing zone.

Safe to re-run: the landing folder is rebuilt from scratch every time, so nothing is appended twice.

Orders are split at 2018-07-01:
    before that date = history, loaded as one batch file
    from that date   = "new" orders, delivered as one small file per day (micro-batches)

    python src/01_ingest.py                 new orders are replayed from the CSV file
    python src/01_ingest.py --skip-stream   new orders are left for Kafka
                                            (run kafka_producer.py, then kafka_consumer.py)
"""
import datetime as dt
import json
import pathlib
import shutil
import sys

import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parents[1]
RAW, LAND, OUT = ROOT / "raw", ROOT / "landing", ROOT / "out"
CUT = "2018-07-01"
SKIP_STREAM = "--skip-stream" in sys.argv

# table name -> the key column that must be present in its file
KEY_COLUMN = {
    "orders": "order_id",
    "order_items": "order_id",
    "order_payments": "order_id",
    "order_reviews": "review_id",
    "customers": "customer_id",
    "sellers": "seller_id",
    "products": "product_id",
    "geolocation": "geolocation_zip_code_prefix",
}
FILES = {name: f"olist_{name}_dataset.csv" for name in KEY_COLUMN}
FILES["category_translation"] = "product_category_name_translation.csv"

shutil.rmtree(LAND, ignore_errors=True)
LAND.mkdir()
OUT.mkdir(exist_ok=True)

log = {}
for name, file_name in FILES.items():
    table = pd.read_csv(RAW / file_name, dtype=str, encoding="utf-8-sig")
    key = KEY_COLUMN.get(name, "product_category_name")
    assert key in table.columns, f"missing key column in {file_name}"

    # lineage: when each row arrived and where it came from
    table["ingested_at"] = dt.datetime.now().isoformat(timespec="seconds")
    table["source_file"] = file_name

    if name == "orders":
        history = table[table.order_purchase_timestamp < CUT]
        new = table[table.order_purchase_timestamp >= CUT].sort_values("order_purchase_timestamp")
        (LAND / "orders").mkdir()
        history.to_parquet(LAND / "orders/batch.parquet", index=False)

        days = 0
        if not SKIP_STREAM:
            # one file per purchase day: the same files kafka_consumer.py writes
            for day, day_orders in new.groupby(new.order_purchase_timestamp.str[:10]):
                day_orders.to_parquet(LAND / f"orders/stream_{day}.parquet", index=False)
                days += 1
        log["orders_batch"] = len(history)
        log["orders_stream"] = len(new)
        log["stream_microbatches"] = days
        log["stream_source"] = "kafka (pending)" if SKIP_STREAM else "file replay"
    else:
        table.to_parquet(LAND / f"{name}.parquet", index=False)
    log[name] = len(table)

json.dump(log, open(OUT / "ingest_log.json", "w"), indent=1)
print(log)
