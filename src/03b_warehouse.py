"""Load the star schema in PostgreSQL 16, then time 3 queries before and after indexes + monthly partitions.

Refuses to run unless the quality gate (03a_quality_gate.py) has passed.

Connection settings come from the environment, with defaults for a local run:
    PGHOST 127.0.0.1, PGPORT 5544, PGUSER postgres, PGPASSWORD postgres, PGDATABASE postgres
"""
import io
import json
import os
import pathlib
import re
import statistics
import sys

import pandas as pd
import psycopg2

ROOT = pathlib.Path(__file__).resolve().parents[1]
STAGING, OUT, SQL = ROOT / "staging", ROOT / "out", ROOT / "sql"

# ------------------------------------------------------------------ 1. the quality gate must have passed
dq_file = OUT / "dq_results.csv"
if not dq_file.exists():
    sys.exit("NOT LOADED: run src/03a_quality_gate.py first")
dq = pd.read_csv(dq_file)
if not dq.passed.all():
    sys.exit("NOT LOADED: the quality gate failed on " + ", ".join(dq[~dq.passed].rule))


def read(name):
    return pd.read_parquet(STAGING / f"{name}.parquet")


orders, items, products, customers, sellers = (
    read("orders_enriched"), read("items"), read("products"), read("customers"), read("sellers"))

# ------------------------------------------------------------------ 2. connect and create the tables
connection = psycopg2.connect(
    host=os.getenv("PGHOST", "127.0.0.1"), port=int(os.getenv("PGPORT", "5544")),
    user=os.getenv("PGUSER", "postgres"), password=os.getenv("PGPASSWORD", "postgres"),
    dbname=os.getenv("PGDATABASE", "postgres"))
connection.autocommit = True
db = connection.cursor()
db.execute((SQL / "schema.sql").read_text())


def copy(table, frame):
    """Bulk-load a DataFrame with COPY (much faster than one INSERT per row)."""
    buffer = io.StringIO()
    frame.to_csv(buffer, index=False, header=False, na_rep="\\N")
    buffer.seek(0)
    db.copy_expert(f"COPY {table}({','.join(frame.columns)}) FROM STDIN WITH (FORMAT csv, NULL '\\N')", buffer)


def key_lookup(table, natural_key, surrogate_key):
    """Map the source id (for example customer_id) to the warehouse key (customer_key)."""
    db.execute(f"SELECT {natural_key},{surrogate_key} FROM dw.{table}")
    return dict(db.fetchall())


# ------------------------------------------------------------------ 3. dimensions
copy("dw.dim_customer", customers[["customer_id", "customer_city", "customer_state", "customer_region"]]
     .set_axis(["customer_id", "city", "state", "region"], axis=1))
copy("dw.dim_seller", sellers[["seller_id", "seller_city", "seller_state"]]
     .set_axis(["seller_id", "city", "state"], axis=1))
copy("dw.dim_product", products[["product_id", "category", "product_weight_g"]]
     .set_axis(["product_id", "category", "weight_g"], axis=1))

orders["payment_type"] = orders.payment_type.fillna("unknown")
copy("dw.dim_payment_type", pd.DataFrame({"payment_type": sorted(orders.payment_type.unique())}))

dates = pd.date_range("2016-09-01", "2018-12-31")
copy("dw.dim_date", pd.DataFrame({
    "date_key": dates.strftime("%Y%m%d"), "full_date": dates.date, "year": dates.year,
    "month": dates.month, "year_month": dates.strftime("%Y-%m"), "weekday": dates.weekday}))

# ------------------------------------------------------------------ 4. fact table: one row per order item
order_columns = ["order_id", "customer_id", "order_purchase_timestamp", "order_status", "payment_type",
                 "delivery_days", "delay_days", "is_late", "review_score"]
f = items.merge(orders[order_columns], on="order_id")
fact = pd.DataFrame({
    "order_id": f.order_id,
    "order_item_id": f.order_item_id,
    "customer_key": f.customer_id.map(key_lookup("dim_customer", "customer_id", "customer_key")),
    "seller_key": f.seller_id.map(key_lookup("dim_seller", "seller_id", "seller_key")),
    "product_key": f.product_id.map(key_lookup("dim_product", "product_id", "product_key")),
    "payment_type_key": f.payment_type.map(key_lookup("dim_payment_type", "payment_type", "payment_type_key")),
    "date_key": f.order_purchase_timestamp.dt.strftime("%Y%m%d"),
    "purchase_date": f.order_purchase_timestamp.dt.date,
    "order_status": f.order_status,
    "price": f.price,
    "freight_value": f.freight_value,
    "delivery_days": f.delivery_days,
    "delay_days": f.delay_days.astype("Int64"),
    "is_late": f.is_late.map({1.0: True, 0.0: False}),
    "review_score": f.review_score.astype("Int64"),
})

# fact_flat = plain table with no indexes (the "before" in the timing test)
copy("dw.fact_flat", fact)

# fact_order_item = same rows, partitioned by month and indexed (the "after")
months = pd.date_range("2016-09-01", "2018-12-01", freq="MS")
for month in months:
    next_month = month + pd.offsets.MonthBegin(1)
    db.execute(f"CREATE TABLE dw.fact_{month:%Y_%m} PARTITION OF dw.fact_order_item "
               f"FOR VALUES FROM ('{month.date()}') TO ('{next_month.date()}')")
db.execute("INSERT INTO dw.fact_order_item SELECT * FROM dw.fact_flat")
for column in ["seller_key", "customer_key", "product_key", "date_key"]:
    db.execute(f"CREATE INDEX ON dw.fact_order_item({column})")
db.execute("ANALYZE")

# ------------------------------------------------------------------ 5. time the queries in sql/queries.sql
db.execute("SET max_parallel_workers_per_gather=0")      # one worker, so timings are comparable
timing = {}
for name, query in re.findall(r"-- name: (\w+)\n(.*?;)", (SQL / "queries.sql").read_text(), re.S):
    timing[name] = {}
    for label, table in [("before", "dw.fact_flat"), ("after", "dw.fact_order_item")]:
        runs = []
        for _ in range(21):
            db.execute("EXPLAIN (ANALYZE, FORMAT JSON) " + query.replace("{fact}", table))
            runs.append(db.fetchone()[0][0]["Execution Time"])
        timing[name][label] = round(statistics.median(runs[1:]), 2)    # first run is a warm-up

# ------------------------------------------------------------------ 6. summary numbers for the report
db.execute("SELECT count(*), count(DISTINCT order_id) FROM dw.fact_order_item")
fact_rows, fact_orders = db.fetchone()

db.execute("""
    SELECT s.state || ' to ' || c.state AS route,
           count(DISTINCT order_id) AS orders,
           count(DISTINCT order_id) FILTER (WHERE is_late)::float / count(DISTINCT order_id) AS late
    FROM dw.fact_order_item
    JOIN dw.dim_customer c USING (customer_key)
    JOIN dw.dim_seller s USING (seller_key)
    WHERE is_late IS NOT NULL
    GROUP BY 1 HAVING count(DISTINCT order_id) >= 200
    ORDER BY late DESC LIMIT 10""")
routes = [{"route": route, "orders": n, "late": late} for route, n, late in db.fetchall()]

dims = {}
for table in ["dim_customer", "dim_seller", "dim_product", "dim_date", "dim_payment_type"]:
    db.execute(f"SELECT count(*) FROM dw.{table}")
    dims[table] = db.fetchone()[0]

# ------------------------------------------------------------------ 7. access control (governance)
db.execute((SQL / "roles.sql").read_text())

summary = {"timing": timing, "fact_rows": fact_rows, "fact_orders": fact_orders,
           "partitions": len(months), "dims": dims, "routes": routes}
json.dump(summary, open(OUT / "warehouse.json", "w"), indent=1)
print(json.dumps(summary, indent=1))
