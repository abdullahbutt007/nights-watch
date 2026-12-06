"""
### Night's Watch: lakehouse maintenance

Keeps the Iceberg tables fast and the object store tidy. Runs nightly at 03:00 UTC, when nothing
else is writing, and runs in Trino, so it needs no Spark.

1. **compact**: `optimize` rewrites the many small files a streaming writer produces into large ones.
2. **expire_snapshots**: drops snapshots older than 7 days (a week of time travel is kept).
3. **remove_orphan_files**: deletes files no snapshot references any more (failed writes, expired data).
4. **analyze**: column statistics for Trino's cost-based optimiser.

Each step fans out over every table (dynamic task mapping) and touches one table at a time.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import nw_common as nw
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import dag


def sql_step(task_id: str, statements: list[str]):
    return SQLExecuteQueryOperator.partial(
        task_id=task_id,
        conn_id=nw.TRINO_CONN_ID,
        max_active_tis_per_dagrun=1,
    ).expand(sql=statements)


@dag(
    dag_id="nightswatch_lake_maintenance",
    schedule="0 3 * * *",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["nights-watch", "iceberg", "maintenance"],
    doc_md=__doc__,
)
def nightswatch_lake_maintenance():
    compact = sql_step("compact", nw.compact_statements())
    expire = sql_step("expire_snapshots", nw.expire_statements())
    orphans = sql_step("remove_orphan_files", nw.orphan_statements())
    stats = sql_step("analyze", nw.analyze_statements())
    compact >> expire >> orphans >> stats


nightswatch_lake_maintenance()
