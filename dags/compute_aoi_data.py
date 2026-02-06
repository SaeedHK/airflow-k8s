"""Compute Temperature Averages for a single AOI.

1. Downloads AOI TIFF from S3
2. Gets fields for the AOI
3. Computes temperature average for each field using polygon masking
4. Stores JSON results in S3

Expected dag_run.conf:
    - tile_id: str - ID of the parent tile
    - aoi_id: str - Single AOI ID to process
    - date: str - Date for temperature computation (YYYY-MM-DD format)
    - aoi_s3_key: str - S3 key to the AOI TIFF
    - force_refresh: bool - Whether to force refresh existing data (optional)
"""

from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

from airflow_k8s.models import ComputeAoiDataDagConfig


def compute_aoi_data_task(**context) -> dict:
    """Compute temperature averages for fields within the AOI."""
    from airflow_k8s.handlers.compute_aoi_data import (
        ComputeAoiDataInput,
        compute_aoi_data,
    )

    conf = context["dag_run"].conf or {}
    config = ComputeAoiDataDagConfig.model_validate(conf)

    inputs = ComputeAoiDataInput(
        tile_id=config.tile_id,
        aoi_id=config.aoi_id,
        date=config.date,
        run_id=context["run_id"],
        aoi_s3_key=config.aoi_s3_key,
        force_refresh=config.force_refresh,
    )
    result = compute_aoi_data(inputs=inputs)
    return result.model_dump()


with DAG(
    dag_id="compute_aoi_data",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    doc_md=__doc__,
) as dag:
    compute_temps = PythonOperator(
        task_id="compute_aoi_data",
        python_callable=compute_aoi_data_task,
    )
