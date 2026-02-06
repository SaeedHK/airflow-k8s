"""Tests for data functions."""

import pytest

from airflow_k8s.handlers.data import (
    get_aoi_by_id,
    get_aois,
    get_fields,
    get_tile_by_id,
    get_tiles,
)


class TestGetTiles:
    """Tests for get_tiles function."""

    def test_returns_single_tile(self):
        tiles = get_tiles()
        assert len(tiles) == 1
        assert tiles[0].id == "tile_001"


class TestGetTileById:
    """Tests for get_tile_by_id function."""

    def test_get_existing_tile(self):
        tile = get_tile_by_id("tile_001")
        assert tile.id == "tile_001"
        assert tile.name == "Amsterdam Region"

    def test_get_nonexistent_tile(self):
        with pytest.raises(ValueError, match="not found"):
            get_tile_by_id("nonexistent")


class TestGetAois:
    """Tests for get_aois function."""

    def test_get_aois_returns_two(self):
        aois = get_aois("tile_001")
        assert len(aois) == 2
        assert aois[0].id == "aoi_001"
        assert aois[1].id == "aoi_002"

    def test_get_aois_nonexistent_tile(self):
        aois = get_aois("nonexistent")
        assert aois == []


class TestGetAoiById:
    """Tests for get_aoi_by_id function."""

    def test_get_existing_aoi(self):
        aoi = get_aoi_by_id("aoi_001", "tile_001")
        assert aoi.id == "aoi_001"
        assert aoi.name == "Vondelpark"

    def test_get_nonexistent_aoi(self):
        with pytest.raises(ValueError, match="not found"):
            get_aoi_by_id("nonexistent", "tile_001")


class TestGetFields:
    """Tests for get_fields function."""

    def test_get_fields_aoi_001(self):
        fields = get_fields("aoi_001")
        assert len(fields) == 1
        assert fields[0].id == "field_001"

    def test_get_fields_aoi_002(self):
        fields = get_fields("aoi_002")
        assert len(fields) == 1
        assert fields[0].id == "field_002"

    def test_get_fields_nonexistent_aoi(self):
        fields = get_fields("nonexistent")
        assert fields == []

    def test_field_geometry_is_valid(self):
        fields = get_fields("aoi_001")
        shapely_poly = fields[0].geometry.to_shapely()
        assert shapely_poly.is_valid
        assert shapely_poly.area > 0
