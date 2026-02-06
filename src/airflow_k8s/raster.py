import io
from typing import Any

import numpy as np
import rasterio
from botocore.client import BaseClient


def store_raster_s3(
    s3_client: BaseClient, bucket: str, key: str, data: np.ndarray, profile: dict[str, Any]
) -> None:
    """Store raster data to S3.

    Args:
        data: 3D array with shape (bands, height, width)
    """

    buffer = io.BytesIO()
    with rasterio.open(buffer, "w", **profile) as dst:
        dst.write(data)
    buffer.seek(0)
    content = buffer.getvalue()

    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=content,
        ContentType="image/tiff",
    )
