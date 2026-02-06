"""S3/MinIO helper functions for AOI thermal processing."""

import boto3

from airflow_k8s.config import config


def get_s3_client():
    """Create a boto3 client for S3/MinIO.

    For AWS S3 with IRSA: uses IAM role credentials automatically.
    For MinIO: uses explicit endpoint and credentials.
    """
    if config.is_aws_s3:
        return boto3.client("s3")
    else:
        return boto3.client(
            "s3",
            endpoint_url=config.s3_host,
            aws_access_key_id=config.s3_access_key,
            aws_secret_access_key=config.s3_secret_key,
        )
