FROM apache/airflow:3.0.4

USER root
RUN apt-get update && apt-get install -y curl && apt-get clean
USER airflow

RUN pip install openpyxl