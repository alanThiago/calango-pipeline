from pathlib import Path

import pytest

DAG_FILE = Path(__file__).resolve().parents[2] / "dags" / "marketplace_ingestion.py"
COLLECTION_TASKS = {"extract_load_users", "extract_load_products", "extract_load_carts"}


def test_taskflow_dependencies_only():
    source = DAG_FILE.read_text(encoding="utf-8")
    for forbidden in (">>", "<<", "set_upstream", "set_downstream", "chain("):
        assert forbidden not in source


@pytest.fixture(scope="module")
def marketplace_dag():
    pytest.importorskip("airflow", reason="Instale o grupo local com uv sync --group airflow")
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(dag_folder=DAG_FILE)
    assert not bag.import_errors
    dag = bag.dags["marketplace_ingestion"]
    return dag


def test_parallel_collection(marketplace_dag):
    assert set(marketplace_dag.task_ids) == COLLECTION_TASKS | {"summarize"}
    for task_id in COLLECTION_TASKS:
        task = marketplace_dag.get_task(task_id)
        assert not task.upstream_task_ids
        assert task.downstream_task_ids == {"summarize"}
    assert marketplace_dag.get_task("summarize").upstream_task_ids == COLLECTION_TASKS


def test_dag_configuration(marketplace_dag):
    assert marketplace_dag.catchup is False
    assert marketplace_dag.timezone.name == "America/Sao_Paulo"
    assert marketplace_dag.start_date.in_timezone(marketplace_dag.timezone).hour == 0
    assert marketplace_dag.params["simulated_delay_seconds"] == 0
    assert marketplace_dag.max_active_runs >= 10
