"""Tests for trigger_download_tiles_data DAG."""

import pytest


class TestTriggerDownloadTilesDataDag:
    """Unit tests for trigger_download_tiles_data DAG."""

    def test_dag_loads(self):
        """Test that the DAG loads without errors."""
        from dags.trigger_download_tiles_data import dag

        assert dag.dag_id == "trigger_download_tiles_data"
        assert dag.schedule is None
        assert dag.catchup is False

    def test_dag_has_expected_tasks(self):
        """Test that the DAG has the expected tasks."""
        from dags.trigger_download_tiles_data import dag

        task_ids = [task.task_id for task in dag.tasks]
        assert "get_tiles" in task_ids
        assert "trigger_download_tile_data" in task_ids
        assert len(task_ids) == 2

    def test_dag_task_dependencies(self):
        """Test that the DAG task dependencies are correct."""
        from dags.trigger_download_tiles_data import dag

        get_tiles_task = dag.get_task("get_tiles")
        trigger_task = dag.get_task("trigger_download_tile_data")

        assert trigger_task.task_id in [t.task_id for t in get_tiles_task.downstream_list]


@pytest.mark.integration
class TestTriggerDownloadTilesDataDagE2E:
    """E2E integration tests for trigger_download_tiles_data DAG."""

    def test_get_tiles_returns_configs(self):
        """Test that get_tiles_task returns valid tile configurations."""
        from dags.trigger_download_tiles_data import get_tiles_task

        configs = get_tiles_task()

        assert len(configs) > 0
        for config in configs:
            assert "tile_id" in config
            assert "date" in config
            assert config["tile_id"].startswith("tile_")

    def test_dag_e2e(self):
        """Test full DAG execution.

        Note: TriggerDagRunOperator fails in dag.test() mode (no Airflow API server),
        but the get_tiles task should complete successfully.
        """
        from dags.trigger_download_tiles_data import dag

        # Note: dag.test() catches ServerResponseError internally and marks run as failed
        dr = dag.test()

        # Verify DAG failed due to TriggerDagRunOperator (expected in test mode)
        assert dr.state == "failed"

        # Verify the failure was specifically from trigger_download_tile_data task
        failed_tasks = [ti for ti in dr.get_task_instances() if ti.state == "failed"]
        assert len(failed_tasks) > 0
        assert all(ti.task_id == "trigger_download_tile_data" for ti in failed_tasks)
