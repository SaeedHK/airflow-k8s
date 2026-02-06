# Dockerfile for Airflow pods that only need DAG definitions (scheduler, webserver, triggerer, dag-processor)

FROM apache/airflow:3.0.2

# Copy DAGs only
COPY --chown=airflow:root dags/ /opt/airflow/dags/
