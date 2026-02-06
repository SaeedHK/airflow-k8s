"""Models package for airflow_k8s."""

from airflow_k8s.models.dag_config import (
    ComputeAoiDataDagConfig,
    DownloadTileDataDagConfig,
)
from airflow_k8s.models.domain import (
    AOI,
    Box,
    FieldModel,
    PolygonGeometry,
    Tile,
)

__all__ = [
    # Domain models
    "AOI",
    "Box",
    "FieldModel",
    "PolygonGeometry",
    "Tile",
    # DAG config models
    "ComputeAoiDataDagConfig",
    "DownloadTileDataDagConfig",
]
