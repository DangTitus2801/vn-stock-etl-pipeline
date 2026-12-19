"""Airflow 3 DagBag integrity, topology, schedule, retries, params, and dw_write pool tests."""

from __future__ import annotations

import datetime as dt
import itertools
import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.airflow

_DAGS_FOLDER = os.getenv(
    "DAGS_FOLDER", str(Path(__file__).resolve().parents[2] / "airflow" / "dags")
)
_EXPECTED_TASKS = [
    "resolve_runtime_params",
    "check_calendar",
    "calendar_gate",
    "extract_market_data",
    "detect_price_revisions",
    "load_bronze",
    "dbt_source_freshness",
    "dbt_seed_and_silver_stg",
    "dbt_snapshot_and_silver_int",
    "dbt_gold_build_and_test",
    "publish_gold_marts",
]
_SOURCE_TASKS = {"check_calendar", "extract_market_data"}
_DW_WRITE_TASKS = {
    "load_bronze",
    "dbt_source_freshness",
    "dbt_seed_and_silver_stg",
    "dbt_snapshot_and_silver_int",
    "dbt_gold_build_and_test",
    "publish_gold_marts",
}


def test_dagbag_loads_vn_stock_pipeline_without_errors() -> None:
    pytest.importorskip("airflow")
    from airflow.dag_processing.dagbag import DagBag
    from airflow.timetables.trigger import CronTriggerTimetable

    dagbag = DagBag(dag_folder=_DAGS_FOLDER)
    assert dagbag.import_errors == {}
    assert "vn_stock_pipeline" in dagbag.dags

    dag = dagbag.dags["vn_stock_pipeline"]
    assert dag is not None
    assert set(dag.task_ids) == set(_EXPECTED_TASKS)
    assert len(dag.tasks) == 11
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert isinstance(dag.timetable, CronTriggerTimetable)
    assert "target_date" in dag.params
    assert dag.params["target_date"] is None

    for task_id in _EXPECTED_TASKS:
        t = dag.get_task(task_id)
        if task_id in _SOURCE_TASKS:
            assert t.retries == 3
            assert t.retry_delay == dt.timedelta(minutes=30)
        else:
            assert t.retries == 2
        if task_id in _DW_WRITE_TASKS:
            assert t.pool == "dw_write", f"{task_id} must use dw_write pool"
        else:
            assert t.pool != "dw_write", f"{task_id} should not hold dw_write lock"

    for upstream, downstream in itertools.pairwise(_EXPECTED_TASKS):
        assert downstream in dag.get_task(upstream).downstream_task_ids
