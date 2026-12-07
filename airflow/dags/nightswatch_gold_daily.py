"""
### Night's Watch: daily gold build

Rebuilds the dbt gold layer for **one day** of silver events.

1. **pick_day**: the `run_date` param if you give one, otherwise the scheduled day.
2. **check_silver**: asks Trino how many silver events that day has. Zero means nothing has landed
   yet, so the run is **skipped**, not failed, and dbt never runs against an empty day.
3. **dbt_build**: `dbt build` for that day only: the gold layer, then the six detectors (Stage 5),
   with every test. Re-running a day replaces its rows and alerts, so retries are safe. The
   evaluation models are excluded: production never has the answer key.

The simulator's days (7 and 8 Dec 2026) are ahead of the wall clock, so trigger with
`{"run_date": "2026-12-08"}` (or `make airflow-gold DAY=2026-12-08`).
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone

import nw_common as nw
from airflow.providers.trino.hooks.trino import TrinoHook
from airflow.sdk import Param, dag, get_current_context, task

try:
    from airflow.sdk.exceptions import AirflowSkipException
except ImportError:  # older 3.x
    from airflow.exceptions import AirflowSkipException

log = logging.getLogger(__name__)


@dag(
    dag_id="nightswatch_gold_daily",
    schedule="@daily",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    params={
        "run_date": Param(
            None,
            type=["null", "string"],
            format="date",
            title="Day to build",
            description="YYYY-MM-DD. Leave empty to build the scheduled day.",
        )
    },
    tags=["nights-watch", "gold", "dbt"],
    doc_md=__doc__,
)
def nightswatch_gold_daily():
    @task
    def pick_day() -> str:
        context = get_current_context()
        day = nw.resolve_day(context["params"].get("run_date"), context.get("data_interval_start"))
        log.info("Building gold for %s", day)
        return day

    @task
    def check_silver(day: str) -> int:
        (events,) = TrinoHook(trino_conn_id=nw.TRINO_CONN_ID).get_first(nw.silver_count_sql(day))
        if not events:
            raise AirflowSkipException(f"No silver events for {day} yet: nothing to build")
        log.info("%s silver events for %s", f"{events:,}", day)
        return events

    @task.bash
    def dbt_build(day: str) -> str:
        return nw.dbt_build_command(day)

    day = pick_day()
    check_silver(day) >> dbt_build(day)


nightswatch_gold_daily()
