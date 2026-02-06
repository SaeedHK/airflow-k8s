"""Domain models for AOI thermal processing."""

from datetime import date

from pydantic import BaseModel, Field
from shapely import Polygon as ShapelyPolygon
from shapely.geometry import mapping, shape


class Box(BaseModel):
    """Bounding box coordinates."""

    min_x: float = Field(description="Minimum X coordinate (west)")
    min_y: float = Field(description="Minimum Y coordinate (south)")
    max_x: float = Field(description="Maximum X coordinate (east)")
    max_y: float = Field(description="Maximum Y coordinate (north)")

    def to_list(self) -> list[float]:
        """Convert Box to list format [min_x, min_y, max_x, max_y]."""
        return [self.min_x, self.min_y, self.max_x, self.max_y]

    @classmethod
    def from_list(cls, coords: list[float]) -> "Box":
        """Create Box from list format [min_x, min_y, max_x, max_y]."""
        return cls(min_x=coords[0], min_y=coords[1], max_x=coords[2], max_y=coords[3])


class PolygonGeometry(BaseModel):
    """GeoJSON-compatible polygon geometry for field boundaries."""

    type: str = Field(default="Polygon", description="GeoJSON geometry type")
    coordinates: list[list[list[float]]] = Field(
        description="GeoJSON polygon coordinates [[[x1,y1], [x2,y2], ...]]"
    )

    def to_shapely(self) -> ShapelyPolygon:
        """Convert to shapely Polygon for spatial operations."""
        geom = shape({"type": self.type, "coordinates": self.coordinates})
        assert isinstance(geom, ShapelyPolygon)
        return geom

    @classmethod
    def from_shapely(cls, polygon: ShapelyPolygon) -> "PolygonGeometry":
        """Create from shapely Polygon."""
        geojson = mapping(polygon)
        return cls(type=geojson["type"], coordinates=geojson["coordinates"])


class Tile(BaseModel):
    """Satellite image tile for thermal data processing."""

    id: str = Field(description="Unique identifier for the tile")
    name: str = Field(description="Human-readable name")
    bounds: Box = Field(description="Geographic bounding box")


class AOI(BaseModel):
    """Area of Interest nested within a Tile."""

    id: str = Field(description="Unique identifier for the AOI")
    tile_id: str = Field(description="ID of the parent tile")
    name: str = Field(description="Human-readable name")
    bounds: Box = Field(description="Geographic bounding box")


class FieldModel(BaseModel):
    """Field nested within an AOI."""

    id: str = Field(description="Unique identifier for the field")
    aoi_id: str = Field(description="ID of the parent AOI")
    name: str = Field(description="Human-readable name")
    geometry: PolygonGeometry = Field(description="Polygon geometry for the field boundary")
    planting_start_date: date = Field(description="Start date of field planting")
