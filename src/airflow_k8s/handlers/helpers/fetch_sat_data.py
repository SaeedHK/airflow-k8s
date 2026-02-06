"""Handlers for fetching Landsat thermal raster data."""

import os
from datetime import date

import numpy as np
import planetary_computer
import rasterio
from pydantic import BaseModel, Field
from pystac_client import Client

from airflow_k8s.models import Box

# Supported satellite collections
# "landsat-c2-l2" (Landsat Collection 2 Level-2)
# "sentinel-2-l2a"
SAT_COLLECTION = os.environ.get("SAT_COLLECTION", "landsat-c2-l2")
SAT_COLLECTION_URL = "https://planetarycomputer.microsoft.com/api/stac/v1"
client = Client.open(SAT_COLLECTION_URL)


class SearchLandsatThermalInput(BaseModel):
    """Input schema for search_landsat_thermal handler."""

    box: Box = Field(description="Bounding box")
    start_date: date = Field(description="Start date")
    end_date: date = Field(description="End date")
    max_cloud_cover: int = Field(
        default=20, ge=0, le=100, description="Maximum cloud cover percentage"
    )
    limit: int = Field(default=10, ge=1, le=100, description="Maximum number of results")
    asset: str = Field(default="lwir11", description="Satellite asset to fetch")


def search_landsat_thermal(inputs: SearchLandsatThermalInput) -> list[dict]:
    """Search for Landsat scenes with thermal data."""
    search = client.search(
        collections=[SAT_COLLECTION],
        bbox=inputs.box.to_list(),
        datetime=f"{inputs.start_date.isoformat()}/{inputs.end_date.isoformat()}",
        query={"eo:cloud_cover": {"lt": inputs.max_cloud_cover}},
        limit=inputs.limit,
    )
    items = list(search.items())
    scenes = []
    for item in items:
        scenes.append(
            {
                "id": item.id,
                "datetime": item.datetime.isoformat() if item.datetime else None,
                "cloud_cover": item.properties.get("eo:cloud_cover"),
                "platform": item.properties.get("platform"),
                "bbox": list(item.bbox) if item.bbox else None,
                "assets": item.assets,
            }
        )
    return scenes


def fetch_thermal_raster(inputs: SearchLandsatThermalInput) -> tuple[np.ndarray, dict]:
    scenes = search_landsat_thermal(inputs)
    if not scenes:
        raise ValueError("No scenes found for the given criteria.")

    # Select the best scene: lowest cloud cover first
    scenes_sorted = sorted(scenes, key=lambda s: (s["cloud_cover"] or 100))
    scene_id = scenes_sorted[0]["id"]
    search = client.search(collections=[SAT_COLLECTION], ids=[scene_id])
    items = list(search.items())
    if not items:
        raise ValueError(f"Scene not found: {scene_id}")

    item = items[0]

    if inputs.asset not in item.assets:
        available = list(item.assets.keys())
        raise ValueError(f"Asset {inputs.asset} not found. Available: {available}")

    asset_data = item.assets[inputs.asset]
    signed_href = planetary_computer.sign(asset_data.href)
    with rasterio.open(signed_href) as src:
        data = src.read(indexes=[1])  # Keep 3D shape (1, height, width)
        transform = src.transform
        profile = src.profile.copy()

    # profile provided by rasterio which includes metadata about the raster
    profile.update(
        driver="GTiff",
        height=data.shape[1],
        width=data.shape[2],
        count=1,
        transform=transform,
        compress="lzw",
    )

    return data, profile
