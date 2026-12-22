# Data governance policy (draft)

Draft for the team to review. Every rule below is implemented in the repository at the place named; change the text if the code changes.

## 1. Data source and licence

- Source: Olist Brazilian E-Commerce Public Dataset, published on Kaggle.
- Licence: CC BY-NC-SA 4.0. The data may be used for this class project with attribution, not for commercial use.
- The raw CSV files are not stored in the repository (`.gitignore`). Each user downloads them from Kaggle.

## 2. Data classification

| Class | Columns | Handling |
| --- | --- | --- |
| Pseudonymous identifiers | `customer_id`, `seller_id`, `order_id` | Already anonymised by Olist. Not shown to the analyst role for customers and sellers. |
| Location | zip code prefix, city, state | Zip prefix is used only to compute distance and is not loaded into the warehouse. |
| Free text | review comment title and message | Not loaded into staging or the warehouse. |
| Business facts | price, freight, dates, review score | Available to all roles. |

The dataset contains no names, emails, phone numbers or full addresses.

## 3. Roles and access

Defined in `sql/roles.sql` and re-applied after every warehouse load.

| Role | Who uses it | Access to schema `dw` |
| --- | --- | --- |
| `postgres` | Pipeline owner (Airflow) | Full. Creates and drops tables. |
| `olist_etl` | Loading jobs | Read and write rows. Cannot create or drop tables. |
| `olist_analyst` | Dashboards and analysts | Read only. Cannot read `customer_id` or `seller_id`. |

Passwords in the repository are for the class demo only. A real deployment would keep them in a secrets store.

## 4. Data quality

Nine rules across four dimensions (completeness, accuracy, consistency, uniqueness) run in `src/03a_quality_gate.py` before every load.

- If any rule fails, the Airflow task `quality_gate` fails and the warehouse is not loaded.
- Results are saved to `out/dq_results.csv` on every run.
- Rows removed during cleaning are written to `rejects/` with a reason, and every cleaning step is logged with rows in and rows out in `out/cleaning_log.csv`.

## 5. Lineage

- Every row in the landing zone carries `ingested_at` and `source_file` (a CSV file name, or `kafka:olist.orders`).
- The pipeline order is fixed by the Airflow DAG `olist_daily_pipeline`, and each run is recorded in the Airflow UI with logs per task.
- The definition of "late" exists in one place only: `src/02_transform.py`.

## 6. Retention and reproducibility

- `landing/`, `staging/` and the `dw` schema are rebuilt from the raw files on every run, so no stale copies accumulate.
- Re-running the pipeline on the same raw files gives the same results, except for query and benchmark timings.
