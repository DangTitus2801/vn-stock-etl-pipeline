"""Airflow 3 ELT DAG for VN30 equities, VNINDEX benchmark, FX rates, and corporate profiles."""

from __future__ import annotations

import datetime as dt
import json
from typing import Any
from zoneinfo import ZoneInfo

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param, get_current_context, task
from airflow.timetables.trigger import CronTriggerTimetable

_TZ_ICT = ZoneInfo("Asia/Ho_Chi_Minh")
_ETL_CLI = "cd /opt/project && /opt/venvs/etl/bin/python -m vn_stock_etl.cli"


def resolve_ict_date(
    mode: str,
    end_date_param: str,
    data_interval_end: dt.datetime | str | None,
    logical_date: dt.datetime | str | None,
    *,
    now_ict: dt.datetime | None = None,
) -> str:
    """Resolve authoritative Asia/Ho_Chi_Minh target date for daily or backfill execution."""
    cleaned_end = (end_date_param or "").strip()
    if mode.strip().lower() == "backfill" and cleaned_end:
        return dt.date.fromisoformat(cleaned_end).isoformat()

    raw_ts = logical_date or data_interval_end
    if isinstance(raw_ts, str) and raw_ts.strip():
        raw_ts = dt.datetime.fromisoformat(raw_ts.strip())
    if isinstance(raw_ts, dt.datetime):
        aware = raw_ts if raw_ts.tzinfo is not None else raw_ts.replace(tzinfo=dt.UTC)
        return aware.astimezone(_TZ_ICT).date().isoformat()

    fallback = now_ict or dt.datetime.now(_TZ_ICT)
    return fallback.astimezone(_TZ_ICT).date().isoformat()


def should_continue_after_calendar(raw_json: str | None) -> bool:
    """Short-circuit downstream tasks cleanly only on HOSE non-trading sessions."""
    text = (raw_json or "").strip()
    if not text:
        raise ValueError("check_calendar returned empty stdout payload")
    payload = json.loads(text)
    status = str(payload.get("status", "")).upper()
    return status == "TRADING"


def _common_cli_env() -> dict[str, str]:
    return {
        "AIRFLOW_RUN_ID": "{{ run_id }}",
        "TARGET_DATE": "{{ ti.xcom_pull(task_ids='resolve_runtime_params')['target_date'] }}",
        "INGESTION_DATE": "{{ ti.xcom_pull(task_ids='resolve_runtime_params')['ingestion_date'] }}",
        "RUN_TYPE": "{{ ti.xcom_pull(task_ids='resolve_runtime_params')['mode'] }}",
        "PIPELINE_MODE": "{{ ti.xcom_pull(task_ids='resolve_runtime_params')['mode'] }}",
        "ATTEMPT": "{{ ti.try_number }}",
    }


with DAG(
    dag_id="vn_stock_pipeline",
    description="S3 Parquet Lake -> dlt Bronze -> dbt Silver/SCD2 -> WAP Gold Marts for VN30.",
    default_args={
        "retries": 2,
        "retry_delay": dt.timedelta(minutes=5),
    },
    schedule=CronTriggerTimetable("0 18 * * 1-5", timezone="Asia/Ho_Chi_Minh"),
    start_date=dt.datetime(2023, 12, 1, tzinfo=_TZ_ICT),
    catchup=False,
    max_active_runs=1,
    tags=["vn30", "elt", "wap"],
    params={
        "mode": Param("daily", enum=["daily", "backfill"], type="string"),
        "start_date": Param("2022-09-07", type="string"),
        "end_date": Param("", type="string"),
        "chunk_months": Param(12, type="integer", minimum=1, maximum=36),
    },
    user_defined_macros={"resolve_ict_date": resolve_ict_date},
    user_defined_filters={"fromjson": json.loads},
) as dag:

    @task(task_id="resolve_runtime_params")
    def resolve_runtime_params() -> dict[str, str]:
        ctx = get_current_context()
        params: dict[str, Any] = ctx["params"]
        mode = str(params.get("mode", "daily")).strip().lower()
        end_param = str(params.get("end_date", "") or "")
        target_date = resolve_ict_date(
            mode,
            end_param,
            ctx.get("data_interval_end"),
            ctx.get("logical_date"),
        )
        return {
            "mode": mode,
            "target_date": target_date,
            "ingestion_date": target_date,
            "start_date": str(params.get("start_date", "2022-09-07")),
            "chunk_months": str(params.get("chunk_months", 12)),
        }

    t_resolve = resolve_runtime_params()

    t_check_calendar = BashOperator(
        task_id="check_calendar",
        bash_command=f"{_ETL_CLI} check-calendar",
        env=_common_cli_env(),
        append_env=True,
        do_xcom_push=True,
    )

    @task.short_circuit(task_id="calendar_gate")
    def calendar_gate(calendar_json: Any) -> bool:
        return should_continue_after_calendar(str(calendar_json or ""))

    t_gate = calendar_gate(t_check_calendar.output)

    t_extract = BashOperator(
        task_id="extract_market_data",
        bash_command=(
            f"{_ETL_CLI} extract "
            "{% if params.mode == 'backfill' %}"
            "--mode backfill "
            "--start '{{ params.start_date }}' "
            "--end \"{{ ti.xcom_pull(task_ids='resolve_runtime_params')['target_date'] }}\" "
            "--chunk-months '{{ params.chunk_months }}' "
            "{% else %}--mode daily{% endif %}"
        ),
        env=_common_cli_env(),
        append_env=True,
        do_xcom_push=True,
    )

    t_detect_revisions = BashOperator(
        task_id="detect_price_revisions",
        bash_command=f"{_ETL_CLI} detect-revisions",
        env=_common_cli_env(),
        append_env=True,
        do_xcom_push=True,
    )

    t_load_bronze = BashOperator(
        task_id="load_bronze",
        pool="dw_write",
        bash_command=f"{_ETL_CLI} load-bronze",
        env={
            **_common_cli_env(),
            "REVISED_SYMBOLS_JSON": (
                "{{ (ti.xcom_pull(task_ids='detect_price_revisions') | fromjson)"
                "['revised_symbols'] | tojson }}"
            ),
        },
        append_env=True,
        do_xcom_push=True,
    )

    t_silver_stg = BashOperator(
        task_id="dbt_seed_and_silver_stg",
        pool="dw_write",
        bash_command=(f"{_ETL_CLI} dbt --cmd seed && {_ETL_CLI} dbt --cmd build --select staging"),
        env=_common_cli_env(),
        append_env=True,
        do_xcom_push=True,
    )

    t_silver_int = BashOperator(
        task_id="dbt_snapshot_and_silver_int",
        pool="dw_write",
        bash_command=(
            f"{_ETL_CLI} dbt --cmd snapshot && {_ETL_CLI} dbt --cmd build --select intermediate"
        ),
        env=_common_cli_env(),
        append_env=True,
        do_xcom_push=True,
    )

    t_gold = BashOperator(
        task_id="dbt_gold_build_and_test",
        pool="dw_write",
        bash_command=(
            f"{_ETL_CLI} dbt --cmd run --select tag:gold "
            "{% if params.mode == 'backfill' %}--full-refresh{% endif %} && "
            f"{_ETL_CLI} dbt --cmd test --select tag:gold"
        ),
        env={
            **_common_cli_env(),
            "RECOMPUTE_FROM_DATE": (
                "{% if params.mode == 'backfill' %}{% else %}"
                "{{ (ti.xcom_pull(task_ids='extract_market_data') | fromjson)['window'][0] }}"
                "{% endif %}"
            ),
            "FULL_REFRESH_SYMBOLS_JSON": (
                "{{ (ti.xcom_pull(task_ids='detect_price_revisions') | fromjson)"
                "['revised_symbols'] | tojson }}"
            ),
        },
        append_env=True,
        do_xcom_push=True,
    )

    t_publish = BashOperator(
        task_id="publish_gold_marts",
        pool="dw_write",
        bash_command=f"{_ETL_CLI} publish",
        env=_common_cli_env(),
        append_env=True,
        do_xcom_push=True,
    )

    (
        t_resolve
        >> t_check_calendar
        >> t_gate
        >> t_extract
        >> t_detect_revisions
        >> t_load_bronze
        >> t_silver_stg
        >> t_silver_int
        >> t_gold
        >> t_publish
    )
