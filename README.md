# Olist delivery performance

Data Engineering class project. The pipeline ingests the Olist e-commerce data (batch files and a Kafka stream),
cleans it, checks its quality, loads a PostgreSQL star schema, and trains a late-delivery model. Airflow orchestrates it.

Data: Olist Brazilian E-Commerce Public Dataset (Kaggle, CC BY-NC-SA 4.0).

## What you need

| Tool | Needed for | Check it is installed |
| --- | --- | --- |
| Python 3.10 or newer | Running scripts from your own terminal | `python --version` |
| The 9 Olist CSV files | Everything | already in `raw\` |
| Docker Desktop (4 GB memory or more) | Airflow, Kafka, the warehouse | `docker --version` |
| Java (JDK 17) | Spark benchmark (`05_benchmark.py`) only | `java -version` |

## The data

The 9 raw CSV files are already in `raw\`. They come from https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce.

## Run the pipeline in Airflow

### 1. Start the stack

Open Docker Desktop, then from inside this folder:

```powershell
docker compose up -d --build
```

The first start downloads and builds everything and takes several minutes. It starts PostgreSQL 16, Kafka and Airflow.
Check that it is up (`airflow-init` should say "Exited (0)", the others "Up"):

```powershell
docker compose ps -a
```

### 2. Run the DAG

1. Open http://localhost:8080 and log in with user `admin`, password `admin`.
2. Find `olist_daily_pipeline` and switch on the toggle on its left. A run starts by itself.
3. Click the DAG name, then **Graph**, to watch the tasks turn green.

```
ingest -> kafka_produce -> kafka_consume -> transform -> quality_gate -> load_warehouse
                                                                      -> mapreduce
                                                                      -> train_model
```

Results appear in `out/` on your computer, the same as when running the scripts by hand.

### 3. Demo: the quality gate stopping a run

1. On the DAG page click the play button (top right), then **Trigger DAG w/ config**.
2. Switch on `bad_file` and click **Trigger**.
3. `quality_gate` turns red and the three tasks after it do not run. Click the red task, then **Logs**, to see `QUALITY GATE FAILED: price above 0`.

The other switch, `use_kafka`, can be turned off to replay the streamed orders from file. Use it if Kafka gives trouble during a demo.

### 4. Look inside the warehouse

```powershell
docker compose exec postgres psql -U postgres -c "SELECT count(*) FROM dw.fact_order_item"
docker compose exec postgres psql -U olist_analyst -d postgres -c "SELECT customer_id FROM dw.dim_customer LIMIT 1"
```

The second command is meant to fail with "permission denied": the analyst role cannot read customer ids.

### 5. Stop

```powershell
docker compose down
```

Add `-v` to also delete the database and the Airflow history.

## Run the scripts by hand (without Airflow)

Run every command from inside this folder, in this order.

```powershell
pip install -r requirements.txt
```

If pip says a version cannot be found, install without the pinned versions:

```powershell
pip install numpy pandas psycopg2-binary pyarrow pyspark scikit-learn scipy statsmodels
```

The warehouse needs PostgreSQL, started here on its own:

```powershell
docker compose up -d postgres
python src/01_ingest.py
python src/02_transform.py
python src/03a_quality_gate.py
python src/03b_warehouse.py
python src/04_mapreduce.py
python src/06_model.py
python src/05_benchmark.py
```

`05_benchmark.py` needs Java and takes about 5 minutes. It is not part of the Airflow DAG.
The two Kafka scripts only work inside Docker, where the Kafka broker is reachable.

## What each file does

| File | What it does | Output |
| --- | --- | --- |
| `src/01_ingest.py` | CSV to Parquet. Orders after 2018-07-01 are replayed from file, or left for Kafka with `--skip-stream` | `landing/`, `out/ingest_log.json` |
| `src/kafka_producer.py` | Sends orders after 2018-07-01 to the Kafka topic `olist.orders` | messages in Kafka |
| `src/kafka_consumer.py` | Reads the topic and writes one file per day | `landing/orders/stream_*.parquet` |
| `src/02_transform.py` | Cleans data, defines "late", computes distance | `staging/`, `out/cleaning_log.csv`, `out/olist_delivered_clean.csv` |
| `src/03a_quality_gate.py` | 9 quality checks; stops the pipeline if one fails | `out/dq_results.csv` |
| `src/03b_warehouse.py` | Star schema, partitions, indexes, query timings, roles | `out/warehouse.json` |
| `src/04_mapreduce.py` | MapReduce by hand: late orders per state | `out/mapreduce.json` |
| `src/05_benchmark.py` | Same job in pandas and PySpark at 3 sizes | `out/benchmark.json` |
| `src/06_model.py` | Predicts late orders at purchase time | `out/model.json` |
| `dags/olist_daily_pipeline.py` | The Airflow DAG | runs in Airflow |
| `docker-compose.yml`, `Dockerfile` | PostgreSQL, Kafka and Airflow | `docker compose up` |
| `sql/schema.sql`, `sql/queries.sql`, `sql/roles.sql` | Warehouse tables, timed queries, access roles | used by `03b_warehouse.py` |
| `docs/er_diagram.md`, `docs/governance_policy.md` | ER diagram and governance policy | read on GitHub |

## Common errors

| Error | Cause | Fix |
| --- | --- | --- |
| `FileNotFoundError: ...raw\olist_orders_dataset.csv` | The CSVs are not in `raw\` | Download them from the Kaggle link and put them in `raw\` |
| `ModuleNotFoundError: No module named ...` | A package is missing | Run the `pip install` commands |
| `FileNotFoundError: ...landing...` or `...staging...` | A script was run out of order | Run `01_ingest.py`, then `02_transform.py` |
| `NOT LOADED: run src/03a_quality_gate.py first` | The warehouse load was run before the gate | Run `03a_quality_gate.py` |
| `connection refused` on port 5544 | PostgreSQL is not running | `docker compose up -d postgres` |
| `port is already allocated` (5544 or 8080) | Another container or program uses the port | `docker rm -f olist-pg`, or stop the other program |
| The DAG is not listed in Airflow | Airflow has not scanned the folder yet, or the file has an error | Wait a minute and refresh; then `docker compose logs airflow-scheduler` |
| `kafka_produce` fails on the first run | Kafka was still starting | It retries by itself after 30 seconds; or trigger with `use_kafka` off |

## Notes

- Timings in `warehouse.json` and `benchmark.json` change from computer to computer. All other results should match.
- The cleaning code (`01_ingest.py`, `02_transform.py`) and the cleaned dataset are also used in our Statistics class project on the same topic. Everything else belongs to this project only.
- The Airflow DAG uses the latest package versions inside Docker (`docker/requirements-pipeline.txt`), separate from `requirements.txt`.
