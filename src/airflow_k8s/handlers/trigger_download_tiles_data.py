"""Trigger download of tiles data.

Handler: get_tiles_handler
"""

from typing import Literal

from pydantic import BaseModel, Field

from airflow_k8s.handlers.data import get_tiles
from airflow_k8s.models import Tile


class GetTilesDataInput(BaseModel):
    """Input schema for get_tiles_handler."""

    pass  # No inputs required for mock data


class GetTilesDataOutput(BaseModel):
    """Output schema for get_tiles_handler."""

    status: Literal["success"] = Field(description="Result status")
    tiles: list[Tile] = Field(description="List of tiles for processing")


def get_tiles_handler(_: GetTilesDataInput) -> GetTilesDataOutput:
    """Get all tiles for processing.

    Returns mock tiles for the thermal processing workflow.
    """

    tiles = get_tiles()

    return GetTilesDataOutput(status="success", tiles=tiles)
