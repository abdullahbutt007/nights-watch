"""Shared logic for the Night's Watch DAGs.

Deliberately free of Airflow imports: everything here is plain Python, so it is unit-tested in the
normal test suite (tests/test_dag_helpers.py) without installing Airflow.
"""

from __future__ import annotations

import json
import os
import shlex
from datetime import date, datetime, timedelta, timezone

TRINO_CONN_ID = "trino_lake"

# Inside the Airflow container (see docker-compose.yml). Overridable for tests.
DBT_BIN = os.environ.get("NW_DBT_BIN", "dbt")
DBT_PROJECT = os.environ.get("NW_DBT_PROJECT", "/opt/nightswatch/dbt")

MAX_BACKFILL_DAYS = 31

# Tables written by the Spark stream (Stage 3).
LAKE_TABLES = ("lake.bronze.raw_events", "lake.silver.events", "lake.silver.quarantine")

# Tables built by dbt (Stage 4b).
GOLD_TABLES = tuple(
    f"lake.gold.{model}"
    for model in (
        "device_hourly_activity",
        "device_baselines",
        "peer_baselines",
        "user_daily_activity",
        "external_destinations_daily",
        "auth_failures_hourly",
    )
)

# Retention for snapshots and orphan files. 7 days is also Trino's built-in minimum, and keeps a week
# of time travel (trino-smoke travels back to the very first commit).
RETENTION = "7d"
COMPACT_TARGET = "128MB"


def parse_day(value: str) -> date:
    """Strict YYYY-MM-DD. Anything else is rejected before it can reach SQL or a shell."""
    try:
        parsed = date.fromisoformat(str(value).strip())
    except ValueError:
        raise ValueError(f"Expected a day as YYYY-MM-DD, got {value!r}") from None
    if parsed.isoformat() != str(value).strip():
        raise ValueError(f"Expected a day as YYYY-MM-DD, got {value!r}")
    return parsed


def resolve_day(param: str | None, interval_start: datetime | None, now: datetime | None = None) -> str:
    """The day a gold run builds: the run_date param if given, else the run's data interval, else yesterday."""
    if param:
        return parse_day(param).isoformat()
    if interval_start is not None:
        return interval_start.date().isoformat()
    now = now or datetime.now(timezone.utc)
    return (now.date() - timedelta(days=1)).isoformat()


def days_between(start: str, end: str) -> list[str]:
    """Every day from start to end inclusive, oldest first (order matters: first-seen flags build on earlier days)."""
    first, last = parse_day(start), parse_day(end)
    if last < first:
        raise ValueError(f"end ({end}) is before start ({start})")
    count = (last - first).days + 1
    if count > MAX_BACKFILL_DAYS:
        raise ValueError(f"{count} days requested; a backfill is capped at {MAX_BACKFILL_DAYS}")
    return [(first + timedelta(days=i)).isoformat() for i in range(count)]


def _day_bounds(day: str) -> str:
    # Same filter as dbt's stg_events, so "has data" here means "dbt will find data".
    d = parse_day(day).isoformat()
    return f"event_time >= timestamp '{d} 00:00:00' AND event_time < timestamp '{d} 00:00:00' + interval '1' day"


def silver_count_sql(day: str) -> str:
    return f"SELECT count(*) FROM lake.silver.events WHERE {_day_bounds(day)}"


def silver_days_sql(start: str, end: str) -> str:
    first, last = parse_day(start).isoformat(), parse_day(end).isoformat()
    return (
        "SELECT DISTINCT cast(cast(event_time AS timestamp) AS date) AS day FROM lake.silver.events "
        f"WHERE event_time >= timestamp '{first} 00:00:00' "
        f"AND event_time < timestamp '{last} 00:00:00' + interval '1' day ORDER BY 1"
    )


def dbt_build_command(day: str) -> str:
    """dbt build for one day: gold, then the detectors. Seeds are skipped (reference data doesn't change
    day to day), and so are the evaluation models: they read the answer key, which production never has."""
    run_vars = json.dumps({"run_date": parse_day(day).isoformat()})
    return (
        f"cd {shlex.quote(DBT_PROJECT)} && {shlex.quote(DBT_BIN)} build --profiles-dir . "
        f"--vars {shlex.quote(run_vars)} --exclude resource_type:seed tag:evaluation"
    )


def compact_statements() -> list[str]:
    return [
        f"ALTER TABLE {t} EXECUTE optimize(file_size_threshold => '{COMPACT_TARGET}')"
        for t in LAKE_TABLES + GOLD_TABLES
    ]


def expire_statements() -> list[str]:
    return [
        f"ALTER TABLE {t} EXECUTE expire_snapshots(retention_threshold => '{RETENTION}')"
        for t in LAKE_TABLES + GOLD_TABLES
    ]


def orphan_statements() -> list[str]:
    return [
        f"ALTER TABLE {t} EXECUTE remove_orphan_files(retention_threshold => '{RETENTION}')"
        for t in LAKE_TABLES + GOLD_TABLES
    ]


def analyze_statements() -> list[str]:
    # Column statistics for Trino's cost-based optimiser, on the tables people actually query.
    return [f"ANALYZE {t}" for t in ("lake.silver.events",) + GOLD_TABLES]
