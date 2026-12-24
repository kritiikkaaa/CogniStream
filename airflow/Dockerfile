# Day 13 Airflow image: use the pinned official runtime plus the pinned Polars
# version needed by the mounted CogniStream transformation modules.
ARG AIRFLOW_IMAGE=apache/airflow:3.4.1
FROM ${AIRFLOW_IMAGE}

RUN pip install --no-cache-dir "polars==1.32.2"
