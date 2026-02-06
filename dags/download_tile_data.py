"""Fetch Thermal Data for Tile.

1. Fetches thermal data for the tile, stores in S3
2. Extracts and stores AOI TIFFs from the tile
3. Triggers compute_aoi_data for each AOI

Expected dag_run.conf:
    - tile_id: str - ID of the tile to process
    - date: str - Date for thermal data (YYYY-MM-DD format)
    - force_refresh: bool - Whether to force refresh existing data (optional)
"""

from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

from airflow_k8s.logger import logger
from airflow_k8s.models import ComputeAoiDataDagConfig, DownloadTileDataDagConfig


def download_tile_data_task(**context) -> dict:
    """Download thermal data for the tile."""
    from airflow_k8s.handlers.download_tile_data import (
        DownloadTileDataInput,
        download_tile_data,
    )

    config = DownloadTileDataDagConfig.model_validate(obj=context["dag_run"].conf or {})
    inputs = DownloadTileDataInput(
        tile_id=config.tile_id,
        date=config.date,
        run_id=context["run_id"],
        force_refresh=config.force_refresh,
    )
    result = download_tile_data(inputs=inputs)
    return result.model_dump()


def extract_aois_task(**context) -> dict:
    """Extract AOI TIFFs from the tile TIFF."""
    from airflow_k8s.handlers.download_tile_data import (
        DownloadTileDataOutput,
        ExtractAoisDataInput,
        extract_aois_data,
    )

    ti = context["ti"]
    config = DownloadTileDataDagConfig.model_validate(obj=context["dag_run"].conf or {})
    download_tile_result = DownloadTileDataOutput.model_validate(
        ti.xcom_pull(task_ids="download_tile_data")
    )

    inputs = ExtractAoisDataInput(
        tile_id=config.tile_id,
        date=config.date,
        run_id=context["run_id"],
        tile_s3_key=download_tile_result.s3_key,
        force_refresh=config.force_refresh,
    )
    result = extract_aois_data(inputs=inputs)
    return result.model_dump()


def prepare_aoi_configs(**context) -> list[dict]:
    """Prepare configuration dicts for each AOI (one config per AOI)."""
    from airflow_k8s.handlers.download_tile_data import (
        ExtractAoisDataOutput,
    )

    ti = context["ti"]
    config = DownloadTileDataDagConfig.model_validate(obj=context["dag_run"].conf or {})
    extract_result = ExtractAoisDataOutput.model_validate(ti.xcom_pull(task_ids="extract_aois"))

    configs: list[dict] = []
    for aoi_result in extract_result.results:
        logger.info("  AOI: %s -> %s", aoi_result.aoi_id, aoi_result.aoi_s3_key)
        downstream_config = ComputeAoiDataDagConfig(
            tile_id=config.tile_id,
            aoi_id=aoi_result.aoi_id,
            date=config.date,
            aoi_s3_key=aoi_result.aoi_s3_key,
            force_refresh=config.force_refresh,
        )
        configs.append(downstream_config.model_dump(mode="json"))

    return configs


with DAG(
    dag_id="download_tile_data",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    doc_md=__doc__,
) as dag:
    # Task 1: Download thermal data for the tile
    download_thermal = PythonOperator(
        task_id="download_tile_data",
        python_callable=download_tile_data_task,
    )

    # Task 2: Extract AOI TIFFs from the tile
    extract_aois = PythonOperator(
        task_id="extract_aois",
        python_callable=extract_aois_task,
    )

    # Task 3: Prepare per-AOI configurations
    prepare_configs = PythonOperator(
        task_id="prepare_aoi_configs",
        python_callable=prepare_aoi_configs,
    )

    # Task 4: Trigger compute_aoi_data DAG for each AOI
    trigger_dag3 = TriggerDagRunOperator.partial(
        task_id="trigger_compute_aoi_data",
        trigger_dag_id="compute_aoi_data",
        wait_for_completion=False,
    ).expand(conf=prepare_configs.output)

    # Dependencies
    download_thermal >> extract_aois >> prepare_configs >> trigger_dag3
