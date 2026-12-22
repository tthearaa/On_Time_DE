"""Quality gate: 9 checks on the cleaned (staging) data. The warehouse is only loaded if all of them pass.

    python src/03a_quality_gate.py              writes out/dq_results.csv, exits with an error if a check fails
    python src/03a_quality_gate.py --bad-file   demo: breaks 3 prices on purpose to show the gate stopping the run
                                                (results go to out/dq_results_bad_file_demo.csv)
"""
import pathlib
import sys

import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parents[1]
STAGING, OUT = ROOT / "staging", ROOT / "out"
BAD_FILE = "--bad-file" in sys.argv

orders = pd.read_parquet(STAGING / "orders_enriched.parquet")
items = pd.read_parquet(STAGING / "items.parquet")
products = pd.read_parquet(STAGING / "products.parquet")

if BAD_FILE:
    items = items.copy()
    items.loc[items.index[:3], "price"] = -5        # deliberately broken input

# (quality dimension, rule, number of rows that break the rule)
checks = [
    ("completeness", "order_id never null", orders.order_id.isna().sum()),
    ("completeness", "customer_state never null", orders.customer_state.isna().sum()),
    ("accuracy", "review score between 1 and 5", (~orders.review_score.dropna().between(1, 5)).sum()),
    ("accuracy", "price above 0", (items.price.astype(float) <= 0).sum()),
    ("accuracy", "delivered after purchase", (orders.delivery_days < 0).sum()),
    ("consistency", "every item has an order", (~items.order_id.isin(orders.order_id)).sum()),
    ("consistency", "every item has a product", (~items.product_id.isin(products.product_id)).sum()),
    ("uniqueness", "one row per order", orders.order_id.duplicated().sum()),
    ("uniqueness", "one row per order item", items.duplicated(["order_id", "order_item_id"]).sum()),
]
results = pd.DataFrame(checks, columns=["dimension", "rule", "failed_rows"])
results["failed_rows"] = results.failed_rows.astype(int)
results["passed"] = results.failed_rows == 0

results.to_csv(OUT / ("dq_results_bad_file_demo.csv" if BAD_FILE else "dq_results.csv"), index=False)
print(results.to_string())

if not results.passed.all():
    sys.exit("QUALITY GATE FAILED: " + ", ".join(results[~results.passed].rule))
print("QUALITY GATE PASSED")
