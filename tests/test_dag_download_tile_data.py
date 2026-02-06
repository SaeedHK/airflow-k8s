"""Tests for download_tile_data DAG."""

import pytest

from airflow_k8s.config import config
from airflow_k8s.s3 import get_s3_client


class TestDownloadTileDataDag:
    """Unit tests for download_tile_data DAG."""

    def test_dag_loads(self):
        """Test that the DAG loads without errors."""
        from dags.download_tile_data import dag

        assert dag.dag_id == "download_tile_data"
        assert dag.schedule is None
        assert dag.catchup is False

    def test_dag_has_expected_tasks(self):
        """Test that the DAG has the expected tasks."""
        from dags.download_tile_data import dag

        task_ids = [task.task_id for task in dag.tasks]
        assert "download_tile_data" in task_ids
        assert "extract_aois" in task_ids
        assert "prepare_aoi_configs" in task_ids
        assert "trigger_compute_aoi_data" in task_ids
        assert len(task_ids) == 4

    def test_dag_task_dependencies(self):
        """Test that the DAG task dependencies are correct."""
        from dags.download_tile_data import dag

        download_task = dag.get_task("download_tile_data")
        extract_task = dag.get_task("extract_aois")
        prepare_task = dag.get_task("prepare_aoi_configs")
        trigger_task = dag.get_task("trigger_compute_aoi_data")

        assert extract_task.task_id in [t.task_id for t in download_task.downstream_list]
        assert prepare_task.task_id in [t.task_id for t in extract_task.downstream_list]
        assert trigger_task.task_id in [t.task_id for t in prepare_task.downstream_list]


@pytest.mark.integration
class TestDownloadTileDataDagE2E:
    """E2E integration tests for download_tile_data DAG (requires MinIO via docker-compose)."""

    def test_dag_e2e(self):
        """Test full DAG execution with MinIO and real Planetary Computer API.

        Note: TriggerDagRunOperator fails in dag.test() mode (no Airflow API server),
        but the upstream tasks (download_tile_data, extract_aois) should complete.
        """
        from dags.download_tile_data import dag

        s3 = get_s3_client()

        # DAG will fail at TriggerDagRunOperator (can't trigger other DAGs in test mode)
        # but upstream tasks should complete and write data to S3
        # Note: dag.test() catches the ServerResponseError internally and marks run as failed
        dr = dag.test(
            run_conf={
                "tile_id": "tile_001",
                "date": "2024-08-24",
            }
        )

        # Verify DAG failed due to TriggerDagRunOperator (expected in test mode)
        assert dr.state == "failed"

        # Verify the failure was specifically from trigger_compute_aoi_data task
        failed_tasks = [ti for ti in dr.get_task_instances() if ti.state == "failed"]
        assert len(failed_tasks) > 0
        assert all(ti.task_id == "trigger_compute_aoi_data" for ti in failed_tasks)

        # Verify tile TIFF was written to S3
        tiles = s3.list_objects_v2(Bucket=config.s3_bucket, Prefix="raw/tiles/")
        assert tiles["KeyCount"] > 0

        # Verify AOI TIFFs were extracted and written to S3
        # AOIs are stored by aoi_id: raw/aois/{aoi_id}/{date}.tif
        aois = s3.list_objects_v2(Bucket=config.s3_bucket, Prefix="raw/aois/")
        aoi_keys_for_date = [
            obj["Key"] for obj in aois.get("Contents", []) if "2024-08-24" in obj["Key"]
        ]
        assert len(aoi_keys_for_date) == 2  # tile_001 has 2 AOIs
