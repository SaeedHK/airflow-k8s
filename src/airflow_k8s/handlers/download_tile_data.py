"""Download tile thermal data.

Handlers: download_tile_data, extract_aois_data
"""

import datetime
import io
from typing import Literal

import numpy as np
import rasterio
from pydantic import BaseModel, Field
from pyproj import Transformer
from rasterio.windows import from_bounds
from rasterio.windows import transform as window_transform

from airflow_k8s.config import config
from airflow_k8s.constants import (
    AOI_THERMAL_KEY_FMT,
    TILE_THERMAL_KEY_FMT,
)
from airflow_k8s.handlers.data import get_aois, get_tile_by_id
from airflow_k8s.handlers.helpers.fetch_sat_data import (
    SearchLandsatThermalInput,
    fetch_thermal_raster,
)
from airflow_k8s.logger import LogContext, logger
from airflow_k8s.models import AOI
from airflow_k8s.raster import store_raster_s3
from airflow_k8s.s3 import get_s3_client


class DownloadTileDataInput(BaseModel):
    """Input schema for download_tile_data handler."""

    run_id: str = Field(description="Run ID of the DAG instance that computes values")
    tile_id: str = Field(description="ID of the tile to fetch thermal data for")
    date: datetime.date = Field(description="Date for which to fetch thermal data")
    force_refresh: bool = Field(
        default=False, description="Whether to force refresh existing data in S3"
    )


class DownloadTileDataOutput(BaseModel):
    """Output schema for download_tile_data handler."""

    status: Literal["success", "exists"] = Field(description="Result status")
    s3_key: str = Field(description="S3 key where the tile TIFF is stored")


def download_tile_data(inputs: DownloadTileDataInput) -> DownloadTileDataOutput:
    """Fetch thermal data for a tile and store in S3."""
    with LogContext(run_id=inputs.run_id, tile_id=inputs.tile_id, date=inputs.date):
        tile = get_tile_by_id(inputs.tile_id)

        s3_key = TILE_THERMAL_KEY_FMT.format(
            tile_id=tile.id, date=inputs.date.isoformat(), run_id=inputs.run_id
        )

        s3_client = get_s3_client()

        # Check if object already exists. This makes the task idempotent.
        if not inputs.force_refresh:
            try:
                s3_client.head_object(Bucket=config.s3_bucket, Key=s3_key)
                logger.info("Tile TIFF already exists")
                return DownloadTileDataOutput(status="exists", s3_key=s3_key)
            except s3_client.exceptions.ClientError:
                pass  # Object does not exist, proceed to fetch and store

        data, profile = fetch_thermal_raster(
            inputs=SearchLandsatThermalInput(
                box=tile.bounds,
                start_date=inputs.date - datetime.timedelta(days=8),
                end_date=inputs.date + datetime.timedelta(days=8),
                limit=10,
            )
        )

        store_raster_s3(
            s3_client=s3_client, bucket=config.s3_bucket, key=s3_key, data=data, profile=profile
        )
        logger.info(f"Fetched thermal raster data for tile and stored in {s3_key}")

        return DownloadTileDataOutput(status="success", s3_key=s3_key)


class ExtractAoisDataInput(BaseModel):
    """Input schema for extract_aois_data handler."""

    run_id: str = Field(description="Run ID of the DAG instance that computes values")
    tile_id: str = Field(description="ID of the tile to extract AOIs from")
    date: datetime.date = Field(description="Date for which to fetch thermal data")
    tile_s3_key: str = Field(description="S3 key to the tile TIFF")
    force_refresh: bool = Field(
        default=False, description="Whether to force refresh existing data in S3"
    )


class AoiExtractResult(BaseModel):
    """Result for a single AOI extraction."""

    aoi_id: str = Field(description="ID of the extracted AOI")
    aoi_s3_key: str = Field(description="S3 key where the AOI TIFF is stored")
    status: Literal["exists", "created"] = Field(description="Extraction status")


class ExtractAoisDataOutput(BaseModel):
    """Output schema for extract_aois_data handler."""

    status: Literal["success"] = Field(description="Result status")
    results: list[AoiExtractResult] = Field(description="Results for each AOI")


def get_aoi_masked_tiff(
    src: rasterio.DatasetReader,
    aoi: AOI,
    transformer: Transformer | None,
) -> tuple[np.ndarray, dict]:
    """Extract AOI window from tile and return data with profile."""

    bounds = aoi.bounds

    # Transform AOI bounds from EPSG:4326 to raster CRS if needed
    if transformer:
        min_x, min_y = transformer.transform(bounds.min_x, bounds.min_y)
        max_x, max_y = transformer.transform(bounds.max_x, bounds.max_y)
    else:
        min_x, min_y = bounds.min_x, bounds.min_y
        max_x, max_y = bounds.max_x, bounds.max_y

    # Get window from bounds
    window = from_bounds(min_x, min_y, max_x, max_y, src.transform)
    window = window.round_offsets().round_lengths()

    # Read data for the window
    data = src.read(window=window)

    # Create new profile for the clipped AOI
    profile = src.profile.copy()
    profile.update(
        {
            "height": window.height,
            "width": window.width,
            "transform": window_transform(window, src.transform),
        }
    )

    return data, profile


def extract_aois_data(inputs: ExtractAoisDataInput) -> ExtractAoisDataOutput:
    """Extract AOI data from tile TIFF and store each AOI as separate TIFF in S3."""
    s3_client = get_s3_client()
    response = s3_client.get_object(Bucket=config.s3_bucket, Key=inputs.tile_s3_key)
    tile_tiff_bytes = response["Body"].read()

    aois = get_aois(inputs.tile_id)
    results = []

    with LogContext(run_id=inputs.run_id, tile_id=inputs.tile_id, date=inputs.date):
        with rasterio.open(io.BytesIO(tile_tiff_bytes)) as tile_src:
            # Create transformer from lat/lon (EPSG:4326) to raster CRS
            transformer = None
            if tile_src.crs and str(tile_src.crs) != "EPSG:4326":
                transformer = Transformer.from_crs("EPSG:4326", tile_src.crs, always_xy=True)

            for aoi in aois:
                aoi_s3_key = AOI_THERMAL_KEY_FMT.format(aoi_id=aoi.id, date=inputs.date.isoformat())

                # Check if already exists (idempotency)
                if not inputs.force_refresh:
                    try:
                        s3_client.head_object(Bucket=config.s3_bucket, Key=aoi_s3_key)
                        logger.info("AOI TIFF already exists", extra={"aoi_id": aoi.id})
                        results.append(
                            AoiExtractResult(aoi_id=aoi.id, aoi_s3_key=aoi_s3_key, status="exists")
                        )
                        continue
                    except s3_client.exceptions.ClientError:
                        pass  # Object does not exist, proceed to extract

                data, profile = get_aoi_masked_tiff(
                    src=tile_src,
                    aoi=aoi,
                    transformer=transformer,
                )
                store_raster_s3(
                    s3_client=s3_client,
                    bucket=config.s3_bucket,
                    key=aoi_s3_key,
                    data=data,
                    profile=profile,
                )
                logger.info(
                    f"Extracted and stored AOI TIFF in {aoi_s3_key}", extra={"aoi_id": aoi.id}
                )
                results.append(
                    AoiExtractResult(aoi_id=aoi.id, aoi_s3_key=aoi_s3_key, status="created")
                )

        return ExtractAoisDataOutput(status="success", results=results)
