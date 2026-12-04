"""Table maintenance: compact small files, tidy manifests, expire old snapshots.

    python -m nightswatch.lake.maintain [--keep-minutes 60] [--retain-last 20]
    make lake-compact

Streaming writes commit every minute, and every commit adds small files and a snapshot. Left alone,
queries slow down (thousands of tiny files to open) and metadata grows forever. This is the routine
job that keeps the tables healthy; Stage 4 schedules it in Airflow.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession

from ..stream.job import load_pipeline_config
from .catalog import lake_session
from .tables import ALL_TABLES


def table_stats(spark: SparkSession, table: str) -> dict:
    f = spark.sql(
        f"SELECT count(*) AS files, coalesce(sum(record_count), 0) AS rows, "
        f"coalesce(sum(file_size_in_bytes), 0) AS bytes FROM {table}.files"
    ).first()
    snaps = spark.sql(f"SELECT count(*) AS n FROM {table}.snapshots").first().n
    return {
        "files": f.files,
        "rows": f.rows,
        "mb": f.bytes / 1e6,
        "snapshots": snaps,
        "avg_file_kb": (f.bytes / f.files / 1e3) if f.files else 0.0,
    }


def fmt(s: dict) -> str:
    return (
        f"{s['rows']:>10,} rows | {s['files']:>5,} files | avg {s['avg_file_kb']:>8,.0f} KB/file "
        f"| {s['mb']:>7,.1f} MB | {s['snapshots']:>4} snapshots"
    )


def maintain(spark: SparkSession, table: str, keep_minutes: int, retain_last: int) -> tuple[dict, dict]:
    short = table.split(".", 1)[1]  # procedures take the name without the catalog
    before = table_stats(spark, table)
    if before["files"] > 1:
        spark.sql(f"""CALL lake.system.rewrite_data_files(
            table => '{short}',
            options => map('min-input-files', '2', 'partial-progress.enabled', 'true'))""")
        spark.sql(f"CALL lake.system.rewrite_manifests('{short}')")
    cutoff = (datetime.now(timezone.utc) - timedelta(minutes=keep_minutes)).strftime("%Y-%m-%d %H:%M:%S")
    spark.sql(f"""CALL lake.system.expire_snapshots(
        table => '{short}', older_than => TIMESTAMP '{cutoff}', retain_last => {retain_last})""")
    return before, table_stats(spark, table)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="nightswatch.lake.maintain")
    ap.add_argument("--keep-minutes", type=int, default=60, help="time-travel window to keep")
    ap.add_argument("--retain-last", type=int, default=20, help="always keep at least this many snapshots")
    args = ap.parse_args(argv)

    spark = lake_session(load_pipeline_config(), "nightswatch-lake-maintain")
    print(
        f"Compacting and expiring snapshots older than {args.keep_minutes} min (keeping at least {args.retain_last})\n"
    )
    for table in ALL_TABLES:
        before, after = maintain(spark, table, args.keep_minutes, args.retain_last)
        print(f"{table}\n  before  {fmt(before)}\n  after   {fmt(after)}\n")
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
