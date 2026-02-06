"""Tests for AOI thermal handlers."""

import datetime
import io
from unittest.mock import MagicMock, patch

import numpy as np
import rasterio
from rasterio.crs import CRS
from rasterio.transform import from_bounds

from airflow_k8s.handlers.compute_aoi_data import (
    ComputeAoiDataInput,
    compute_aoi_data,
    get_average_temp,
)
from airflow_k8s.handlers.download_tile_data import (
    ExtractAoisDataInput,
    extract_aois_data,
)
from airflow_k8s.models import PolygonGeometry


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


class TestExtractAverageTempPolygon:
    """Tests for get_average_temp function."""

    def test_extract_temp_from_polygon(self):
        """Test extracting temperature from a polygon."""
        # Create a mock TIFF covering the area
        tiff_bytes = create_mock_tiff(
            width=100,
            height=100,
            bounds=(0, 0, 1, 1),
            fill_value=30000,  # Raw Landsat value
        )

        # Create a polygon in the middle of the TIFF
        geometry = PolygonGeometry(
            coordinates=[[[0.3, 0.3], [0.7, 0.3], [0.7, 0.7], [0.3, 0.7], [0.3, 0.3]]]
        )

        with rasterio.open(io.BytesIO(tiff_bytes)) as src:
            avg_temp = get_average_temp(src, geometry, transformer=None)

        # Expected: (30000 * 0.00341802 + 149) - 273.15 ≈ -21.61°C
        assert avg_temp is not None
        assert -22 < avg_temp < -21

    def test_extract_temp_no_overlap(self):
        """Test extracting temperature when polygon doesn't overlap."""
        tiff_bytes = create_mock_tiff(bounds=(0, 0, 1, 1))

        # Create a polygon outside the TIFF bounds
        geometry = PolygonGeometry(coordinates=[[[10, 10], [11, 10], [11, 11], [10, 11], [10, 10]]])

        with rasterio.open(io.BytesIO(tiff_bytes)) as src:
            avg_temp = get_average_temp(src, geometry, transformer=None)

        assert avg_temp is None


class TestExtractAoisData:
    """Tests for extract_aois_data handler."""

    @patch("airflow_k8s.handlers.download_tile_data.store_raster_s3")
    @patch("airflow_k8s.handlers.download_tile_data.get_s3_client")
    def test_extract_aois_data_success(self, mock_get_s3_client, mock_store_raster):
        """Test successful AOI extraction."""
        # Create mock tile TIFF
        tiff_bytes = create_mock_tiff(
            width=1000,
            height=1000,
            bounds=(4.8, 52.3, 4.9, 52.4),  # tile_001 bounds
            fill_value=30000,
        )

        # Setup mock S3 client
        mock_client = MagicMock()
        mock_client.get_object.return_value = {
            "Body": MagicMock(read=lambda: tiff_bytes),
        }

        # Simulate ClientError exception for head_object (object doesn't exist)
        mock_client.exceptions = MagicMock()
        mock_client.exceptions.ClientError = Exception
        mock_client.head_object.side_effect = Exception("NoSuchKey")

        mock_get_s3_client.return_value = mock_client

        inputs = ExtractAoisDataInput(
            run_id="test_run",
            tile_id="tile_001",
            date=datetime.date(2025, 6, 1),
            tile_s3_key="raw/tiles/tile_001/2025-06-01.tif",
        )

        result = extract_aois_data(inputs)

        assert result.status == "success"
        assert len(result.results) == 2  # Two AOIs for tile_001

        # Verify store_raster_s3 was called for each AOI
        assert mock_store_raster.call_count == 2


class TestComputeAoiData:
    """Tests for compute_aoi_data handler."""

    @patch("airflow_k8s.handlers.compute_aoi_data.get_s3_client")
    def test_compute_aoi_data_success(self, mock_get_s3_client):
        """Test successful field temperature computation."""
        # Create mock AOI TIFF covering the AOI bounds
        tiff_bytes = create_mock_tiff(
            width=100,
            height=100,
            bounds=(4.85, 52.35, 4.87, 52.37),  # aoi_001 bounds
            fill_value=30000,
        )

        # Setup mock S3 client
        mock_client = MagicMock()
        mock_client.get_object.return_value = {
            "ResponseMetadata": {"HTTPStatusCode": 200},
            "Body": MagicMock(read=lambda: tiff_bytes),
        }

        # Simulate NoSuchKey exception for head_object (force compute)
        mock_client.exceptions = MagicMock()
        mock_client.exceptions.ClientError = Exception
        mock_client.head_object.side_effect = Exception("NoSuchKey")

        mock_get_s3_client.return_value = mock_client

        inputs = ComputeAoiDataInput(
            run_id="test_run",
            tile_id="tile_001",
            aoi_id="aoi_001",
            date=datetime.date(2025, 6, 1),
            aoi_s3_key="raw/aois/aoi_001/2025-06-01.tif",
        )

        result = compute_aoi_data(inputs)

        assert result.status == "success"
        assert result.aoi_id == "aoi_001"
        assert result.fields_processed == 1  # One field for aoi_001

        # Verify S3 put was called for each field result
        assert mock_client.put_object.call_count == 1

    @patch("airflow_k8s.handlers.compute_aoi_data.get_s3_client")
    def test_compute_aoi_data_idempotent(self, mock_get_s3_client):
        """Test idempotency - skip existing results."""
        tiff_bytes = create_mock_tiff(
            width=100,
            height=100,
            bounds=(4.85, 52.35, 4.87, 52.37),  # aoi_001 bounds
            fill_value=30000,
        )

        mock_client = MagicMock()
        mock_client.get_object.return_value = {
            "ResponseMetadata": {"HTTPStatusCode": 200},
            "Body": MagicMock(read=lambda: tiff_bytes),
        }

        # head_object succeeds - result already exists
        mock_client.head_object.return_value = {}
        mock_client.exceptions = MagicMock()

        mock_get_s3_client.return_value = mock_client

        inputs = ComputeAoiDataInput(
            run_id="test_run",
            tile_id="tile_001",
            aoi_id="aoi_001",
            date=datetime.date(2025, 6, 1),
            aoi_s3_key="raw/aois/aoi_001/2025-06-01.tif",
        )

        result = compute_aoi_data(inputs)

        assert result.status == "success"
        # Results should show "exists" status
        for field_result in result.results:
            assert field_result.status == "exists"

        # put_object should not be called since results already exist
        mock_client.put_object.assert_not_called()
