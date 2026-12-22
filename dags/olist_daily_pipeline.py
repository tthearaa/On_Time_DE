"""Airflow DAG: the Olist pipeline from raw CSV files to the warehouse and the model.

    ingest -> kafka_produce -> kafka_consume -> transform -> quality_gate -> load_warehouse
                                                                          -> mapreduce
                                                                          -> train_model

Each task runs one script from src/. If the quality gate fails, nothing after it runs.

Two switches can be set when triggering the DAG ("Trigger DAG w/ config" in the UI):
    use_kafka  true  = orders after 2018-07-01 travel through Kafka (default)
               false = the same orders are replayed from file, without Kafka
    bad_file   true  = feed the quality gate deliberately broken data, to show it stopping the run
"""
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

PYTHON = "/opt/airflow/pipeline-venv/bin/python"   # the pipeline's own environment (see Dockerfile)
SRC = "/opt/project/src"                            # the project folder, mounted by docker-compose.yml

with DAG(
    dag_id="olist_daily_pipeline",
    description="Olist delivery data: ingest, clean, quality gate, warehouse, model",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,                 # do not back-fill one run per day since start_date
    max_active_runs=1,             # the scripts overwrite shared folders, so never run two at once
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
    params={
        "use_kafka": Param(True, type="boolean", description="Send the streamed orders through Kafka"),
        "bad_file": Param(False, type="boolean", description="Demo: break the data so the quality gate fails"),
    },
    tags=["olist"],
) as dag:

    ingest = BashOperator(
        task_id="ingest",
        bash_command=f"{PYTHON} {SRC}/01_ingest.py {{{{ '--skip-stream' if params.use_kafka else '' }}}}",
    )

    kafka_produce = BashOperator(
        task_id="kafka_produce",
        bash_command=(
            "{% if params.use_kafka %}" + f"{PYTHON} {SRC}/kafka_producer.py"
            + "{% else %}echo 'use_kafka is false: orders were replayed from file by the ingest task'{% endif %}"
        ),
    )

    kafka_consume = BashOperator(
        task_id="kafka_consume",
        bash_command=(
            "{% if params.use_kafka %}" + f"{PYTHON} {SRC}/kafka_consumer.py"
            + "{% else %}echo 'use_kafka is false: nothing to consume'{% endif %}"
        ),
    )

    transform = BashOperator(
        task_id="transform",
        bash_command=f"{PYTHON} {SRC}/02_transform.py",
    )

    quality_gate = BashOperator(
        task_id="quality_gate",
        bash_command=f"{PYTHON} {SRC}/03a_quality_gate.py {{{{ '--bad-file' if params.bad_file else '' }}}}",
        retries=0,                 # a failed check will fail again, so do not retry
    )

    load_warehouse = BashOperator(
        task_id="load_warehouse",
        bash_command=f"{PYTHON} {SRC}/03b_warehouse.py",
    )

    mapreduce = BashOperator(
        task_id="mapreduce",
        bash_command=f"{PYTHON} {SRC}/04_mapreduce.py",
    )

    train_model = BashOperator(
        task_id="train_model",
        bash_command=f"{PYTHON} {SRC}/06_model.py",
    )

    ingest >> kafka_produce >> kafka_consume >> transform >> quality_gate
    quality_gate >> [load_warehouse, mapreduce, train_model]
