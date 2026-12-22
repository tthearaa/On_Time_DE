# Airflow image plus a separate virtual environment for the pipeline scripts.
# The scripts get their own environment so their packages (pandas, scikit-learn, ...)
# cannot clash with the versions Airflow itself needs.
FROM apache/airflow:2.11.2-python3.11

COPY docker/requirements-pipeline.txt /tmp/requirements-pipeline.txt
RUN PIP_USER=false python -m venv /opt/airflow/pipeline-venv \
 && PIP_USER=false /opt/airflow/pipeline-venv/bin/pip install --no-cache-dir -r /tmp/requirements-pipeline.txt
