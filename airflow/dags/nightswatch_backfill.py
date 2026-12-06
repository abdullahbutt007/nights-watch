"""
### Night's Watch: backfill the gold layer

Rebuilds gold for a **range of days**, oldest first, one day at a time.

1. **plan**: expands `start`..`end` (inclusive, at most 31 days) and asks Trino which of those days
   actually have silver data. Days with none are logged and left out.
2. **dbt_build**: one mapped task per day (dynamic task mapping), run strictly in sequence,
   because `external_destinations_daily` flags first-seen destinations from earlier days.

Why not Airflow's built-in backfill? It walks the DAG's *schedule* (logical dates), and this data
is dated ahead of the wall clock. A param-driven range also lets you rebuild any slice on demand,
for example after fixing a model.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone

import nw_common as nw
from airflow.providers.trino.hooks.trino import TrinoHook
from airflow.sdk import Param, dag, get_current_context, task

log = logging.getLogger(__name__)


@dag(
    dag_id="nightswatch_backfill",
    schedule=None,
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    params={
        "start": Param("2026-12-07", type="string", format="date", title="First day"),
        "end": Param("2026-12-08", type="string", format="date", title="Last day (inclusive)"),
    },
    tags=["nights-watch", "gold", "dbt", "backfill"],
    doc_md=__doc__,
)
def nightswatch_backfill():
    @task
    def plan() -> list[str]:
        params = get_current_context()["params"]
        requested = nw.days_between(params["start"], params["end"])
        rows = TrinoHook(trino_conn_id=nw.TRINO_CONN_ID).get_records(nw.silver_days_sql(params["start"], params["end"]))
        with_data = {str(row[0]) for row in rows}
        days = [d for d in requested if d in with_data]
        skipped = [d for d in requested if d not in with_data]
        if skipped:
            log.info("No silver data, skipping: %s", ", ".join(skipped))
        log.info("Backfilling %d day(s): %s", len(days), ", ".join(days) or "none")
        return days

    @task.bash(max_active_tis_per_dagrun=1, retries=2)
    def dbt_build(day: str) -> str:
        return nw.dbt_build_command(day)

    dbt_build.expand(day=plan())


nightswatch_backfill()
