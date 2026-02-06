"""Compute AOI temperature data.

Handler: compute_aoi_data
"""

import datetime
import io
import json
from typing import Literal

import numpy as np
import rasterio
from pydantic import BaseModel, Field
from pyproj import Transformer
from rasterio.mask import mask
from shapely.geometry import mapping
from shapely.ops import transform as shapely_transform

from airflow_k8s.config import config
from airflow_k8s.constants import AOI_THERMAL_KEY_FMT, FIELD_RESULTS_KEY_FMT
from airflow_k8s.handlers.data import get_fields
from airflow_k8s.logger import LogContext, logger
from airflow_k8s.models import PolygonGeometry
from airflow_k8s.s3 import get_s3_client

# Landsat Collection 2 Level-2 surface temperature scaling
# temp_kelvin = value * 0.00341802 + 149.0
SCALE = 0.00341802
OFFSET = 149.0


def get_average_temp(
    src: rasterio.DatasetReader,
    geometry: PolygonGeometry,
    transformer: Transformer | None,
) -> float | None:
    """Extract pixels within polygon geometry and return average temperature in Celsius.

    Args:
        src: The rasterio dataset reader
        geometry: Polygon geometry in EPSG:4326
        transformer: Coordinate transformer from EPSG:4326 to raster CRS.
            If None, geometry is assumed to be in the raster's CRS already.
    """
    # Convert to shapely polygon
    shapely_polygon = geometry.to_shapely()

    # Transform polygon from lat/lon to raster CRS if needed
    if transformer:
        shapely_polygon = shapely_transform(
            lambda x, y, z=None: transformer.transform(x, y),
            shapely_polygon,  # type: ignore[arg-type]
        )

    # Use rasterio mask to extract pixels within polygon
    try:
        masked_data, _ = mask(
            dataset=src,
            shapes=[mapping(shapely_polygon)],
            crop=True,
            all_touched=True,
            nodata=0,
        )
    except ValueError:
        # Polygon doesn't overlap with raster
        return None

    # Get first band and filter valid pixels
    data = masked_data[0]
    valid = data[data > 0]

    if len(valid) == 0:
        return None

    # Convert to Celsius: (value * scale + offset) - 273.15
    average_value = float(np.mean(valid.astype(np.float32)))
    temp_celsius = (average_value * SCALE) + OFFSET - 273.15
    return float(np.mean(temp_celsius))


class ComputeAoiDataInput(BaseModel):
    """Input schema for compute_aoi_data handler."""

    run_id: str = Field(description="Run ID of the DAG instance that computes values")
    tile_id: str = Field(description="ID of the parent tile")
    aoi_id: str = Field(description="Single AOI ID to process")
    date: datetime.date = Field(description="Date for temperature computation")
    aoi_s3_key: str = Field(description="S3 key to the AOI TIFF")
    force_refresh: bool = Field(
        default=False, description="Whether to force refresh existing data in S3"
    )


class FieldComputeResult(BaseModel):
    """Result for a single field temperature computation."""

    field_id: str = Field(description="ID of the computed field")
    status: Literal["exists", "computed"] = Field(description="Computation status")
    s3_key: str = Field(description="S3 key where the result is stored")
    average_temperature_c: float | None = Field(
        default=None, description="Average temperature in Celsius"
    )


class ComputeAoiDataOutput(BaseModel):
    """Output schema for compute_aoi_data handler."""

    status: Literal["success"] = Field(description="Result status")
    aoi_id: str = Field(description="ID of the processed AOI")
    fields_processed: int = Field(description="Number of fields processed")
    results: list[FieldComputeResult] = Field(description="Results for each field")


def compute_aoi_data(inputs: ComputeAoiDataInput) -> ComputeAoiDataOutput:
    """Compute temperature averages for fields within a single AOI."""
    with LogContext(
        run_id=inputs.run_id, tile_id=inputs.tile_id, aoi_id=inputs.aoi_id, date=inputs.date
    ):
        client = get_s3_client()

        # Use provided aoi_s3_key or construct it
        key = inputs.aoi_s3_key
        if not key:
            key = AOI_THERMAL_KEY_FMT.format(
                aoi_id=inputs.aoi_id,
                date=inputs.date.isoformat(),
            )

        # Read AOI TIFF from S3
        response = client.get_object(Bucket=config.s3_bucket, Key=key)
        if response["ResponseMetadata"]["HTTPStatusCode"] != 200:
            logger.error(f"Could not find object {key}")
            raise FileNotFoundError(f"s3://{config.s3_bucket}/{key}")

        tiff_bytes = response["Body"].read()

        results = []

        with rasterio.open(io.BytesIO(tiff_bytes)) as src:
            # Create transformer from lat/lon (EPSG:4326) to raster CRS
            transformer = None
            if src.crs and str(src.crs) != "EPSG:4326":
                transformer = Transformer.from_crs("EPSG:4326", src.crs, always_xy=True)

            # Get fields for this AOI
            fields = get_fields(inputs.aoi_id)

            for field in fields:
                field_result_key = FIELD_RESULTS_KEY_FMT.format(
                    field_id=field.id,
                    date=inputs.date.isoformat(),
                )

                # Check if result already exists (idempotency)
                if not inputs.force_refresh:
                    try:
                        client.head_object(Bucket=config.s3_bucket, Key=field_result_key)
                        logger.info(
                            "Field result already exists",
                            extra={"field_id": field.id},
                        )
                        results.append(
                            FieldComputeResult(
                                field_id=field.id,
                                status="exists",
                                s3_key=field_result_key,
                            )
                        )
                        continue
                    except client.exceptions.ClientError:
                        pass  # Object does not exist, proceed to compute

                # Compute average temperature using polygon masking
                avg_temp = get_average_temp(
                    src=src,
                    geometry=field.geometry,
                    transformer=transformer,
                )

                field_result = {
                    "field_id": field.id,
                    "field_name": field.name,
                    "aoi_id": inputs.aoi_id,
                    "date": inputs.date.isoformat(),
                    "average_temperature_c": (round(avg_temp, 2) if avg_temp is not None else None),
                }

                # Store result to S3
                client.put_object(
                    Bucket=config.s3_bucket,
                    Key=field_result_key,
                    Body=json.dumps(field_result, indent=2).encode("utf-8"),
                    ContentType="application/json",
                )

                logger.info(
                    "Field data computed and stored",
                    extra={
                        "aoi_id": inputs.aoi_id,
                        "field_id": field.id,
                        "field_name": field.name,
                        "avg_temp": avg_temp,
                    },
                )

                results.append(
                    FieldComputeResult(
                        field_id=field.id,
                        status="computed",
                        s3_key=field_result_key,
                        average_temperature_c=(
                            round(avg_temp, 2) if avg_temp is not None else None
                        ),
                    )
                )

        return ComputeAoiDataOutput(
            status="success",
            aoi_id=inputs.aoi_id,
            fields_processed=len(results),
            results=results,
        )
