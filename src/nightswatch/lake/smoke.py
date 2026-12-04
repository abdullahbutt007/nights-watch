"""Lakehouse smoke test: prove storage + catalog + Spark/Iceberg work before streaming into them.

    python -m nightswatch.lake.smoke        (inside the Spark container: `make lake-smoke`)

Creates a throwaway table, exercises every Iceberg feature the pipeline relies on, then drops it.
"""

from __future__ import annotations

import sys

from ..stream.job import load_pipeline_config
from .catalog import lake_session

NS = "smoke"
T = f"lake.{NS}.events"


def main() -> int:
    cfg = load_pipeline_config()
    print(f"Connecting to Iceberg catalog at {cfg['lake']['uri']} (storage {cfg['lake']['s3_endpoint']})...")
    spark = lake_session(cfg, "nightswatch-lake-smoke", master="local[2]")
    sql = spark.sql
    results: list[tuple[str, bool, str]] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        results.append((name, ok, detail))
        print(f"  {'PASS' if ok else 'FAIL'}  {name}" + (f"  ({detail})" if detail and not ok else ""), flush=True)

    def count(table: str = T) -> int:
        return sql(f"SELECT count(*) AS n FROM {table}").first().n

    def snapshots() -> list[int]:
        return [r.snapshot_id for r in sql(f"SELECT snapshot_id FROM {T}.snapshots ORDER BY committed_at").collect()]

    try:
        sql(f"DROP TABLE IF EXISTS {T} PURGE")
        sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{NS}")
        sql(f"""
            CREATE TABLE {T} (event_id STRING, event_time TIMESTAMP, host STRING, bytes BIGINT)
            USING iceberg PARTITIONED BY (days(event_time))
        """)
        check("Create a partitioned Iceberg table through the REST catalog", True)

        sql(f"""INSERT INTO {T} VALUES
            ('e1', TIMESTAMP '2026-12-07 01:20:00', 'ENG-L057', 100),
            ('e2', TIMESTAMP '2026-12-07 01:21:00', 'ENG-L057', 200),
            ('e3', TIMESTAMP '2026-12-07 09:00:00', 'FIN-L001', 300)""")
        first = snapshots()[-1]
        sql(f"""INSERT INTO {T} VALUES
            ('e4', TIMESTAMP '2026-12-08 10:00:00', 'SAL-L010', 400),
            ('e5', TIMESTAMP '2026-12-08 10:05:00', 'SAL-L010', 500)""")
        check("Write and read back (2 commits)", count() == 5, f"count={count()}")

        partitions = sql(f"SELECT count(*) AS n FROM {T}.partitions").first().n
        check("Data partitioned by day", partitions == 2, f"partitions={partitions}")

        files = [r.file_path for r in sql(f"SELECT file_path FROM {T}.files").collect()]
        in_s3 = bool(files) and all(f.startswith("s3://warehouse/") for f in files)
        check("Data files stored in S3 (SeaweedFS)", in_s3, f"{files[:2]}")

        then = sql(f"SELECT count(*) AS n FROM {T} VERSION AS OF {first}").first().n
        check("Time travel: query the table as of the first commit", then == 3, f"as-of count={then}")

        sql(f"ALTER TABLE {T} ADD COLUMN app_protocol STRING")
        sql(f"INSERT INTO {T} VALUES ('e6', TIMESTAMP '2026-12-08 11:00:00', 'ENG-L001', 600, 'ssh')")
        row = sql(f"SELECT count(*) AS n, count(app_protocol) AS with_proto FROM {T}").first()
        check("Schema evolution: add a column, old rows read as null", (row.n, row.with_proto) == (6, 1), f"{row}")

        sql(f"""
            MERGE INTO {T} t
            USING (SELECT 'e1' AS event_id UNION ALL SELECT 'e7') s ON t.event_id = s.event_id
            WHEN NOT MATCHED THEN INSERT (event_id, event_time, host, bytes)
                 VALUES (s.event_id, TIMESTAMP '2026-12-08 12:00:00', 'OPS-L002', 700)
        """)
        check("MERGE: insert only ids not already present (idempotent upsert)", count() == 7, f"count={count()}")

        sql(f"CALL lake.system.rollback_to_snapshot('{NS}.events', {first})")
        check("Rollback the table to an earlier snapshot", count() == 3, f"count={count()}")

        n_snap = len(snapshots())
        check("Snapshot history kept (one per commit, rollback keeps them)", n_snap >= 4, f"snapshots={n_snap}")
    except Exception as exc:  # noqa: BLE001
        check("Unexpected error", False, f"{type(exc).__name__}: {str(exc)[:400]}")
    finally:
        try:
            sql(f"DROP TABLE IF EXISTS {T} PURGE")
            sql(f"DROP NAMESPACE IF EXISTS lake.{NS}")
            print("  (cleaned up the smoke-test table)")
        except Exception as exc:  # noqa: BLE001
            print(f"  cleanup failed: {exc}")
        spark.stop()

    passed = sum(ok for _, ok, _ in results)
    print(f"\n{passed}/{len(results)} checks passed")
    return 0 if results and passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
