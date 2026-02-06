"""Pydantic models for DAG configurations.

These models validate dag_run.conf at trigger time.
"""

import datetime

from pydantic import BaseModel, Field


class DownloadTileDataDagConfig(BaseModel):
    """Configuration for download_tile_data DAG.

    Expected dag_run.conf:
        - tile_id: str - ID of the tile to process
        - date: str - Date for thermal data (YYYY-MM-DD format)
        - force_refresh: bool - Whether to force refresh existing data (optional)
    """

    tile_id: str = Field(description="ID of the tile to process")
    date: datetime.date = Field(description="Date for thermal data")
    force_refresh: bool = Field(default=False, description="Whether to force refresh existing data")


class ComputeAoiDataDagConfig(BaseModel):
    """Configuration for compute_aoi_data DAG.

    Expected dag_run.conf:
        - tile_id: str - ID of the parent tile
        - aoi_id: str - Single AOI ID to process
        - date: str - Date for temperature computation (YYYY-MM-DD format)
        - aoi_s3_key: str - S3 key to the AOI TIFF
        - force_refresh: bool - Whether to force refresh existing data (optional)
    """

    tile_id: str = Field(description="ID of the parent tile")
    aoi_id: str = Field(description="Single AOI ID to process")
    date: datetime.date = Field(description="Date for temperature computation")
    aoi_s3_key: str = Field(description="S3 key to the AOI TIFF")
    force_refresh: bool = Field(default=False, description="Whether to force refresh existing data")
