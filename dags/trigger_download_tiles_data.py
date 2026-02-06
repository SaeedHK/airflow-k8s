"""AOI Thermal Processing Orchestrator.

This DAG orchestrates the thermal processing workflow by:
1. Getting all tiles from the handler
2. Triggering download_tile_data DAG for each tile
"""

from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

from airflow_k8s.logger import logger
from airflow_k8s.models import DownloadTileDataDagConfig


def get_tiles_task(**context) -> list[dict]:
    """Get all tiles for processing."""
    from airflow_k8s.handlers.trigger_download_tiles_data import (
        GetTilesDataInput,
        get_tiles_handler,
    )

    result = get_tiles_handler(GetTilesDataInput())

    # Use a known date with available Landsat data (Planetary Computer data availability)
    # TODO: Replace with dynamic date logic when real-time data is needed
    target_date = datetime(2024, 8, 24).date()

    configs: list[dict] = []
    for tile in result.tiles:
        logger.info("  Preparing trigger config for tile_id=%s", tile.id)
        downstream_config = DownloadTileDataDagConfig(tile_id=tile.id, date=target_date)
        configs.append(downstream_config.model_dump(mode="json"))

    return configs


with DAG(
    dag_id="trigger_download_tiles_data",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    doc_md=__doc__,
) as dag:
    get_tiles = PythonOperator(
        task_id="get_tiles",
        python_callable=get_tiles_task,
    )

    trigger_download_tile_data = TriggerDagRunOperator.partial(
        task_id="trigger_download_tile_data",
        trigger_dag_id="download_tile_data",
        wait_for_completion=False,
    ).expand(conf=get_tiles.output)

    get_tiles >> trigger_download_tile_data
