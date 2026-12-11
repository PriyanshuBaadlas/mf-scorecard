"""Load the DAG with Airflow (skipped where Airflow is not installed, e.g. on Windows)."""
from pathlib import Path

import pytest

pytest.importorskip("airflow")

from airflow.models import DagBag  # noqa: E402

DAGS = Path(__file__).resolve().parents[1] / "dags"


def test_dag_loads_with_expected_tasks():
    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    assert bag.import_errors == {}
    dag = bag.dags["mf_scorecard"]
    order = ["refresh_universe", "backfill_history", "check_quality", "compute_scorecard"]
    for upstream, downstream in zip(order, order[1:]):
        assert dag.get_task(upstream).downstream_task_ids == {downstream}
    assert dag.get_task("check_quality").retries == 0
