"""Shared pytest fixtures for tests."""

import io
import os
import tempfile

import numpy as np
import pytest
import rasterio
from rasterio.crs import CRS
from rasterio.transform import from_bounds

# Configure Airflow before any imports (Airflow initializes at import time)
_airflow_tmp = tempfile.mkdtemp()
os.environ["AIRFLOW_HOME"] = _airflow_tmp
os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = f"sqlite:///{_airflow_tmp}/airflow.db"
os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"
os.environ["AIRFLOW__CORE__UNIT_TEST_MODE"] = "True"

# Point S3 to local MinIO for integration tests
os.environ["S3_HOST"] = "http://localhost:9000"
os.environ["S3_ACCESS_KEY"] = "minioadmin"
os.environ["S3_SECRET_KEY"] = "minioadmin"
os.environ["S3_BUCKET"] = "airflow-data"

# Initialize the Airflow database
from airflow.utils.db import initdb  # noqa: E402

initdb()


def create_mock_tiff(
    width: int = 100,
    height: int = 100,
    bounds: tuple = (0, 0, 1, 1),
    crs: str = "EPSG:4326",
    fill_value: int = 30000,
) -> bytes:
    """Create a mock GeoTIFF in memory."""
    transform = from_bounds(*bounds, width, height)
    data = np.full((1, height, width), fill_value, dtype=np.uint16)

    buffer = io.BytesIO()
    with rasterio.open(
        buffer,
        "w",
        driver="GTiff",
        height=height,
        width=width,
        count=1,
        dtype=np.uint16,
        crs=CRS.from_string(crs),
        transform=transform,
    ) as dst:
        dst.write(data)

    buffer.seek(0)
    return buffer.read()


@pytest.fixture
def mock_tiff_aoi_001() -> bytes:
    """Create a mock TIFF covering aoi_001 bounds."""
    return create_mock_tiff(
        width=100,
        height=100,
        bounds=(4.85, 52.35, 4.87, 52.37),
        fill_value=30000,
    )


@pytest.fixture
def mock_tiff_tile_001() -> bytes:
    """Create a mock TIFF covering tile_001 bounds."""
    return create_mock_tiff(
        width=1000,
        height=1000,
        bounds=(4.8, 52.3, 4.9, 52.4),
        fill_value=30000,
    )
