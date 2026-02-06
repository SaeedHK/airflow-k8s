"""Data functions for AOI thermal processing."""

from datetime import date

from airflow_k8s.models import AOI, Box, FieldModel, PolygonGeometry, Tile


def get_tiles() -> list[Tile]:
    """Return mock tiles."""
    return [
        Tile(
            id="tile_001",
            name="Amsterdam Region",
            bounds=Box(min_x=4.8, min_y=52.3, max_x=4.9, max_y=52.4),
        ),
    ]


def get_tile_by_id(tile_id: str) -> Tile:
    """Return a specific tile by ID."""
    for tile in get_tiles():
        if tile.id == tile_id:
            return tile
    raise ValueError(f"Tile with ID {tile_id} not found")


def get_aois(tile_id: str) -> list[AOI]:
    """Return mock AOIs for a given parent tile."""
    aois_data = {
        "tile_001": [
            ("aoi_001", "Vondelpark", 4.85, 52.35, 4.87, 52.37),
            ("aoi_002", "Amstelpark", 4.87, 52.35, 4.89, 52.37),
        ],
    }

    aoi_data = aois_data.get(tile_id, [])
    return [
        AOI(
            id=aoi_id,
            tile_id=tile_id,
            name=name,
            bounds=Box(min_x=min_x, min_y=min_y, max_x=max_x, max_y=max_y),
        )
        for aoi_id, name, min_x, min_y, max_x, max_y in aoi_data
    ]


def get_aoi_by_id(aoi_id: str, tile_id: str) -> AOI:
    """Return a specific AOI by ID."""
    for aoi in get_aois(tile_id):
        if aoi.id == aoi_id:
            return aoi
    raise ValueError(f"AOI with ID {aoi_id} not found")


def get_fields(aoi_id: str) -> list[FieldModel]:
    """Return mock fields for a given AOI."""
    fields_data: dict[str, list[tuple[str, str, list[list[float]], date]]] = {
        "aoi_001": [
            (
                "field_001",
                "North Field",
                [
                    [4.855, 52.355],
                    [4.865, 52.355],
                    [4.865, 52.365],
                    [4.855, 52.365],
                    [4.855, 52.355],
                ],
                date(2025, 3, 15),
            ),
        ],
        "aoi_002": [
            (
                "field_002",
                "South Field",
                [
                    [4.875, 52.355],
                    [4.885, 52.355],
                    [4.885, 52.365],
                    [4.875, 52.365],
                    [4.875, 52.355],
                ],
                date(2025, 4, 1),
            ),
        ],
    }

    field_data = fields_data.get(aoi_id, [])
    return [
        FieldModel(
            id=field_id,
            aoi_id=aoi_id,
            name=name,
            geometry=PolygonGeometry(coordinates=[coords]),
            planting_start_date=planting_date,
        )
        for field_id, name, coords, planting_date in field_data
    ]
