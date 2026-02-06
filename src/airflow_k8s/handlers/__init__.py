"""AOI thermal processing handlers.

A 3-DAG workflow for processing thermal data across tiles and AOIs.

Data Flow:
    DAG1 --> [for each Tile] --> DAG2 --> [for each batch] --> DAG3

S3 Paths:
    - Tile thermal: s3://airflow-data/raw/{tile_id}/{date}/{run_id}.tif
    - Results: s3://airflow-data/results/{tile_id}/{date}/{run_id}.json
"""

from airflow_k8s.handlers import (
    compute_aoi_data,
    download_tile_data,
    trigger_download_tiles_data,
)

__all__ = [
    "trigger_download_tiles_data",
    "download_tile_data",
    "compute_aoi_data",
]
