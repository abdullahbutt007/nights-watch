"""Trino smoke test: a second engine reads exactly what Spark wrote, through the same catalog.

python -m nightswatch.analytics.trino_smoke       (`make trino-smoke`)
"""

from __future__ import annotations

import time

from .trino_client import connect, query, render

SILVER = "lake.silver.events"
BRONZE = "lake.bronze.raw_events"


def one(conn, sql: str):
    return query(conn, sql)[1][0]


def main() -> int:
    conn = connect()
    results: list[tuple[str, bool, str]] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        results.append((name, ok, detail))
        print(f"  {'PASS' if ok else 'FAIL'}  {name}" + (f"  ({detail})" if detail else ""), flush=True)

    print("Night's Watch — Trino on the lakehouse\n")
    schemas = {r[0] for r in query(conn, "SHOW SCHEMAS FROM lake")[1]}
    check(
        "Trino sees the lakehouse through the Iceberg REST catalog",
        {"bronze", "silver"} <= schemas,
        f"schemas: {', '.join(sorted(schemas))}",
    )

    rows, distinct = one(conn, f"SELECT count(*), count(DISTINCT event_id) FROM {SILVER}")
    check("Silver readable, one row per event", rows > 0 and rows == distinct, f"{rows:,} rows, {distinct:,} ids")

    (metadata_rows,) = one(conn, 'SELECT sum(record_count) FROM lake.silver."events$files"')
    check(
        "Full scan agrees with Iceberg metadata (written by Spark)",
        metadata_rows == rows,
        f"scan {rows:,} vs metadata {metadata_rows:,}",
    )

    ids = query(conn, f"SELECT schema_id, count(*) FROM {BRONZE} WHERE topic = 'nw.raw.network' GROUP BY 1 ORDER BY 1")[
        1
    ]
    check("Bronze raw bytes readable, schema ids intact", len(ids) >= 1, ", ".join(f"id {i}: {n:,}" for i, n in ids))

    first_snapshot = one(conn, 'SELECT snapshot_id FROM lake.silver."events$snapshots" ORDER BY committed_at LIMIT 1')[
        0
    ]
    (then,) = one(conn, f"SELECT count(*) FROM {SILVER} FOR VERSION AS OF {first_snapshot}")
    check("Time travel (FOR VERSION AS OF the first commit)", 0 < then < rows, f"{then:,} then vs {rows:,} now")

    with_proto, non_network = one(
        conn,
        f"""SELECT count(app_protocol),
        count_if(app_protocol IS NOT NULL AND event_type <> 'network') FROM {SILVER}""",
    )
    check(
        "Evolved column visible (app_protocol, network v2 only)",
        with_proto > 0 and non_network == 0,
        f"{with_proto:,} rows with app_protocol",
    )

    (partitions,) = one(conn, 'SELECT count(*) FROM lake.silver."events$partitions"')
    check("Partitions visible (event day x type)", partitions >= 4, f"{partitions} partitions")

    t0 = time.perf_counter()
    cols, agg = query(
        conn,
        f"""
        SELECT date(event_time) AS day, event_type, count(*) AS events,
               count(DISTINCT src_host) AS devices, round(sum(coalesce(bytes_out, 0)) / 1e9, 2) AS gb_out
        FROM {SILVER} GROUP BY 1, 2 ORDER BY 1, 2""",
    )
    secs = time.perf_counter() - t0
    check(f"Aggregate over every event in {secs:.2f}s", True)
    print("\n" + render(cols, agg))

    passed = sum(ok for _, ok, _ in results)
    print(f"\n{passed}/{len(results)} checks passed")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
