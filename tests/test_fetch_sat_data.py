"""Integration tests for AOI thermal handlers using moto."""

import datetime

import numpy as np
import pytest

from airflow_k8s.handlers.helpers.fetch_sat_data import (
    SearchLandsatThermalInput,
    fetch_thermal_raster,
    search_landsat_thermal,
)
from airflow_k8s.models import Box

# Landsat Collection 2 Level-2 surface temperature scaling
# temp_kelvin = value * 0.00341802 + 149.0
SCALE = 0.00341802
OFFSET = 149.0


@pytest.mark.integration
class TestFetchThermalRasterRealAPI:
    """Real integration tests that call Planetary Computer API."""

    def test_search_landsat_thermal_amsterdam(self):
        """Search for Landsat thermal scenes over Amsterdam."""
        # Amsterdam region - use wider date range and higher cloud cover for reliability
        box = Box(min_x=4.85, min_y=52.36, max_x=4.92, max_y=52.39)
        scenes = search_landsat_thermal(
            SearchLandsatThermalInput(
                box=box,
                start_date=datetime.date(2024, 1, 1),
                end_date=datetime.date(2024, 12, 31),
                max_cloud_cover=50,
                limit=10,
            )
        )

        # Verify scenes were found
        assert len(scenes) > 0

        # Verify scene metadata structure
        scene = scenes[0]
        assert "id" in scene and scene["id"] is not None
        assert "datetime" in scene
        assert "cloud_cover" in scene
        assert "platform" in scene
        assert "bbox" in scene
        assert "assets" in scene

        # Verify cloud cover is within requested range
        assert scene["cloud_cover"] is None or scene["cloud_cover"] < 50

    def test_search_landsat_thermal_berlin(self):
        """Search for Landsat thermal scenes over Berlin."""
        box = Box(min_x=13.37, min_y=52.51, max_x=13.42, max_y=52.54)
        scenes = search_landsat_thermal(
            SearchLandsatThermalInput(
                box=box,
                start_date=datetime.date(2024, 1, 1),
                end_date=datetime.date(2024, 12, 31),
                max_cloud_cover=50,
                limit=10,
            )
        )

        # Verify scenes were found
        assert len(scenes) > 0

        # Verify scene metadata structure
        scene = scenes[0]
        assert "id" in scene and scene["id"] is not None
        assert "assets" in scene and len(scene["assets"]) > 0

    def test_fetch_thermal_raster_real(self):
        """Fetch actual thermal raster data from Planetary Computer."""
        box = Box(min_x=13.37, min_y=52.51, max_x=13.42, max_y=52.54)
        inputs = SearchLandsatThermalInput(
            box=box,
            start_date=datetime.date(2024, 1, 1),
            end_date=datetime.date(2024, 12, 31),
            max_cloud_cover=50,
            limit=10,
        )
        data, profile = fetch_thermal_raster(inputs)

        # Verify data structure - 3D array (bands, height, width)
        assert data is not None
        assert isinstance(data, np.ndarray)
        assert data.ndim == 3
        assert data.shape[0] == 1  # Single band
        assert data.shape[1] > 0 and data.shape[2] > 0

        # Verify profile contains required GeoTIFF metadata
        assert "crs" in profile and profile["crs"] is not None
        assert "transform" in profile and profile["transform"] is not None
        assert "width" in profile and profile["width"] == data.shape[2]
        assert "height" in profile and profile["height"] == data.shape[1]
        assert "dtype" in profile

        # Verify data contains valid thermal values (not all zeros/nodata)
        valid_pixels = data[data > 0]
        assert len(valid_pixels) > 0, "Raster contains no valid thermal data"

        # Convert to Celsius and verify temperature range is reasonable
        # Land surface temps can range from -50°C (arctic) to 70°C (hot desert/pavement)
        temp_kelvin = valid_pixels.astype(np.float32) * SCALE + OFFSET
        temp_celsius = temp_kelvin - 273.15
        assert temp_celsius.min() > -50, f"Temperature too low: {temp_celsius.min()}°C"
        assert temp_celsius.max() < 70, f"Temperature too high: {temp_celsius.max()}°C"

        # Verify mean temperature is in a typical range (-20°C to 50°C)
        mean_temp = temp_celsius.mean()
        assert -20 < mean_temp < 50, f"Mean temperature out of range: {mean_temp}°C"
