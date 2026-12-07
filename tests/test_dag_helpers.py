"""The DAGs' plain-Python helpers. No Airflow needed (the DAGs themselves: tests/test_dags.py)."""

import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "airflow" / "dags"))

import nw_common as nw  # noqa: E402


def test_parse_day_is_strict():
    assert nw.parse_day("2026-12-08").isoformat() == "2026-12-08"
    for bad in ["2026-12-8", "08/12/2026", "2026-12-08'; DROP TABLE x; --", "2026-13-01", ""]:
        with pytest.raises(ValueError):
            nw.parse_day(bad)


def test_resolve_day_prefers_param_then_interval_then_yesterday():
    start = datetime(2026, 12, 5, tzinfo=timezone.utc)
    now = datetime(2026, 12, 6, 15, 0, tzinfo=timezone.utc)
    assert nw.resolve_day("2026-12-08", start, now) == "2026-12-08"
    assert nw.resolve_day(None, start, now) == "2026-12-05"
    assert nw.resolve_day("", None, now) == "2026-12-05"


def test_days_between_is_inclusive_ordered_and_capped():
    assert nw.days_between("2026-12-07", "2026-12-08") == ["2026-12-07", "2026-12-08"]
    assert nw.days_between("2026-12-08", "2026-12-08") == ["2026-12-08"]
    assert nw.days_between("2026-12-30", "2027-01-02")[-1] == "2027-01-02"
    with pytest.raises(ValueError, match="before"):
        nw.days_between("2026-12-08", "2026-12-07")
    with pytest.raises(ValueError, match="capped"):
        nw.days_between("2026-01-01", "2026-12-31")


def test_dbt_command_builds_one_day_without_seeds():
    cmd = nw.dbt_build_command("2026-12-08")
    assert " build --profiles-dir . " in cmd
    assert """--vars '{"run_date": "2026-12-08"}'""" in cmd
    assert cmd.endswith("--exclude resource_type:seed tag:evaluation"), "production never reads the answer key"
    with pytest.raises(ValueError):
        nw.dbt_build_command("tomorrow; rm -rf /")


def test_silver_filter_matches_dbt_staging():
    # The "does this day have data?" check must use the same window as dbt's stg_events.
    sql = nw.silver_count_sql("2026-12-08")
    assert "event_time >= timestamp '2026-12-08 00:00:00'" in sql
    assert "event_time < timestamp '2026-12-08 00:00:00' + interval '1' day" in sql
    staging = (Path(__file__).resolve().parents[1] / "dbt" / "models" / "staging" / "stg_events.sql").read_text()
    assert "where event_time >= timestamp '{{ var(\"run_date\") }} 00:00:00'" in staging
    assert "event_time <  timestamp '{{ var(\"run_date\") }} 00:00:00' + interval '1' day" in staging


def test_maintenance_covers_every_table_with_safe_retention():
    tables = nw.LAKE_TABLES + nw.GOLD_TABLES
    for statements in (nw.compact_statements(), nw.expire_statements(), nw.orphan_statements()):
        assert len(statements) == len(tables)
        assert all(any(f"ALTER TABLE {t} " in s for s in statements) for t in tables)
    assert all("'7d'" in s for s in nw.expire_statements() + nw.orphan_statements())
    gold_models = {p.stem for p in (Path(__file__).resolve().parents[1] / "dbt" / "models" / "gold").glob("*.sql")}
    assert {t.split(".")[-1] for t in nw.GOLD_TABLES} == gold_models
