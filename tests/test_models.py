"""Tests for domain models."""

from datetime import date

from shapely import Polygon as ShapelyPolygon

from airflow_k8s.models import (
    AOI,
    Box,
    FieldModel,
    PolygonGeometry,
    Tile,
)


class TestBox:
    """Tests for Box model."""

    def test_to_list(self):
        box = Box(min_x=1.0, min_y=2.0, max_x=3.0, max_y=4.0)
        assert box.to_list() == [1.0, 2.0, 3.0, 4.0]

    def test_from_list(self):
        box = Box.from_list([1.0, 2.0, 3.0, 4.0])
        assert box.min_x == 1.0
        assert box.min_y == 2.0
        assert box.max_x == 3.0
        assert box.max_y == 4.0


class TestPolygonGeometry:
    """Tests for PolygonGeometry model."""

    def test_default_type(self):
        poly = PolygonGeometry(coordinates=[[[0, 0], [1, 0], [1, 1], [0, 1], [0, 0]]])
        assert poly.type == "Polygon"

    def test_to_shapely(self):
        coords = [[[0, 0], [1, 0], [1, 1], [0, 1], [0, 0]]]
        poly = PolygonGeometry(coordinates=coords)
        shapely_poly = poly.to_shapely()

        assert isinstance(shapely_poly, ShapelyPolygon)
        assert shapely_poly.area == 1.0
        assert shapely_poly.is_valid

    def test_from_shapely(self):
        shapely_poly = ShapelyPolygon([(0, 0), (2, 0), (2, 2), (0, 2), (0, 0)])
        poly = PolygonGeometry.from_shapely(shapely_poly)

        assert poly.type == "Polygon"
        assert len(poly.coordinates) == 1  # Outer ring
        assert len(poly.coordinates[0]) == 5  # 5 points (closed ring)

    def test_roundtrip(self):
        original_coords = [[[0, 0], [1, 0], [1, 1], [0, 1], [0, 0]]]
        poly = PolygonGeometry(coordinates=original_coords)

        shapely_poly = poly.to_shapely()
        roundtrip_poly = PolygonGeometry.from_shapely(shapely_poly)

        assert roundtrip_poly.type == "Polygon"
        # Area should be preserved
        assert roundtrip_poly.to_shapely().area == poly.to_shapely().area


class TestFieldModel:
    """Tests for FieldModel model."""

    def test_create_field(self):
        geometry = PolygonGeometry(coordinates=[[[0, 0], [1, 0], [1, 1], [0, 1], [0, 0]]])
        field = FieldModel(
            id="field_001",
            aoi_id="aoi_001",
            name="Test Field",
            geometry=geometry,
            planting_start_date=date(2025, 3, 15),
        )

        assert field.id == "field_001"
        assert field.aoi_id == "aoi_001"
        assert field.name == "Test Field"
        assert field.geometry.type == "Polygon"
        assert field.planting_start_date == date(2025, 3, 15)


class TestTile:
    """Tests for Tile model."""

    def test_create_tile(self):
        tile = Tile(
            id="tile_001",
            name="Test Tile",
            bounds=Box(min_x=4.7, min_y=52.2, max_x=5.1, max_y=52.5),
        )
        assert tile.id == "tile_001"
        assert tile.name == "Test Tile"


class TestAOI:
    """Tests for AOI model."""

    def test_create_aoi(self):
        aoi = AOI(
            id="aoi_001",
            tile_id="tile_001",
            name="Test AOI",
            bounds=Box(min_x=4.865, min_y=52.358, max_x=4.868, max_y=52.360),
        )
        assert aoi.id == "aoi_001"
        assert aoi.tile_id == "tile_001"
