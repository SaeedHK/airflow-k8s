"""Tests for compute_aoi_data DAG."""

import json

import pytest

from airflow_k8s.config import config
from airflow_k8s.s3 import get_s3_client


class TestComputeAoiDataDag:
    """Unit tests for compute_aoi_data DAG."""

    def test_dag_loads(self):
        """Test that the DAG loads without errors."""
        from dags.compute_aoi_data import dag

        assert dag.dag_id == "compute_aoi_data"
        assert dag.schedule is None
        assert dag.catchup is False

    def test_dag_has_expected_tasks(self):
        """Test that the DAG has the expected tasks."""
        from dags.compute_aoi_data import dag

        task_ids = [task.task_id for task in dag.tasks]
        assert "compute_aoi_data" in task_ids
        assert len(task_ids) == 1


@pytest.mark.integration
class TestComputeAoiDataDagE2E:
    """E2E integration tests for compute_aoi_data DAG (requires MinIO via docker-compose)."""

    def test_dag_e2e(self, mock_tiff_aoi_001):
        """Test full DAG execution with MinIO."""
        from dags.compute_aoi_data import dag

        s3 = get_s3_client()

        aoi_s3_key = "raw/aois/aoi_001/2025-06-01.tif"
        s3.put_object(Bucket=config.s3_bucket, Key=aoi_s3_key, Body=mock_tiff_aoi_001)

        dag.test(
            run_conf={
                "tile_id": "tile_001",
                "aoi_id": "aoi_001",
                "date": "2025-06-01",
                "aoi_s3_key": aoi_s3_key,
            }
        )

        # Verify field result was written to S3
        response = s3.list_objects_v2(Bucket=config.s3_bucket, Prefix="results/fields/")
        assert response["KeyCount"] > 0

        # Verify result content
        result_key = response["Contents"][0]["Key"]
        obj = s3.get_object(Bucket=config.s3_bucket, Key=result_key)
        stored_data = json.loads(obj["Body"].read().decode("utf-8"))
        assert "field_id" in stored_data
        assert "average_temperature_c" in stored_data
