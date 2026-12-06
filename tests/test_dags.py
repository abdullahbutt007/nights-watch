"""Every DAG imports cleanly and has the shape we expect. Runs only where Airflow is installed (CI's dags job)."""

import os
import sys
from pathlib import Path

import pytest

os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "false")
pytest.importorskip("airflow")

DAGS = Path(__file__).resolve().parents[1] / "airflow" / "dags"
sys.path.insert(0, str(DAGS))

try:
    from airflow.dag_processing.dagbag import DagBag
except ImportError:  # older 3.x
    from airflow.models.dagbag import DagBag


@pytest.fixture(scope="module")
def dagbag():
    # Airflow 3.3 dropped include_examples (examples are governed by AIRFLOW__CORE__LOAD_EXAMPLES, set above).
    try:
        return DagBag(dag_folder=str(DAGS), include_examples=False)
    except TypeError:
        return DagBag(dag_folder=str(DAGS))


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_expected_dags(dagbag):
    assert set(dagbag.dag_ids) == {"nightswatch_gold_daily", "nightswatch_backfill", "nightswatch_lake_maintenance"}


def test_gold_daily_shape(dagbag):
    dag = dagbag.dags["nightswatch_gold_daily"]
    assert set(dag.task_ids) == {"pick_day", "check_silver", "dbt_build"}
    assert dag.get_task("check_silver").downstream_task_ids == {"dbt_build"}
    assert "run_date" in dag.params
    assert dag.max_active_runs == 1 and not dag.catchup


def test_backfill_runs_days_one_at_a_time(dagbag):
    dag = dagbag.dags["nightswatch_backfill"]
    assert set(dag.task_ids) == {"plan", "dbt_build"}
    assert dag.get_task("dbt_build").max_active_tis_per_dagrun == 1
    assert {"start", "end"} <= set(dag.params.keys())
    assert dag.schedule is None or str(dag.timetable.summary).lower() in {"none", "never"}


def test_maintenance_order(dagbag):
    dag = dagbag.dags["nightswatch_lake_maintenance"]
    chain = ["compact", "expire_snapshots", "remove_orphan_files", "analyze"]
    for upstream, downstream in zip(chain[:-1], chain[1:], strict=True):
        assert dag.get_task(upstream).downstream_task_ids == {downstream}
    assert all(dag.get_task(t).max_active_tis_per_dagrun == 1 for t in chain)
