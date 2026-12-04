"""Tour the lakehouse: table health, time travel, and a first look at what the data reveals.

python -m nightswatch.lake.explore        (`make lake-explore`)
"""

from __future__ import annotations

from ..stream.job import load_pipeline_config
from .catalog import lake_session
from .maintain import fmt, table_stats
from .tables import ALL_TABLES, SILVER


def section(title: str) -> None:
    print(f"\n{'=' * 78}\n  {title}\n{'=' * 78}")


def main() -> int:
    spark = lake_session(load_pipeline_config(), "nightswatch-lake-explore")
    sql = spark.sql

    section("Tables")
    for table in ALL_TABLES:
        print(f"  {table:<26} {fmt(table_stats(spark, table))}")

    section("Silver: events by day and type (each is an Iceberg partition)")
    sql(f"""SELECT date(event_time) AS day, event_type, count(*) AS events
            FROM {SILVER} GROUP BY 1, 2 ORDER BY 1, 2""").show(50, truncate=False)

    section("Time travel: what did silver contain at earlier commits?")
    snaps = sql(f"SELECT snapshot_id, committed_at FROM {SILVER}.snapshots ORDER BY committed_at").collect()
    if snaps:
        picks = sorted({0, len(snaps) // 3, 2 * len(snaps) // 3, len(snaps) - 1})
        print(f"  {len(snaps)} snapshots retained. Querying a few of them:\n")
        for i in picks:
            s = snaps[i]
            as_of = f"{SILVER} VERSION AS OF {s.snapshot_id}"
            r = sql(f"SELECT count(*) AS n, max(event_time) AS latest FROM {as_of}").first()
            print(
                f"  snapshot #{i + 1:<4} committed {str(s.committed_at)[:19]}  ->  {r.n:>9,} events, "
                f"latest event at {str(r.latest)[:19]}"
            )
        print(f"\n  Try it yourself:  SELECT ... FROM {SILVER} VERSION AS OF <snapshot_id>")
        print(f"               or:  SELECT ... FROM {SILVER} TIMESTAMP AS OF '<yyyy-mm-dd hh:mm:ss>'")

    section("A first look: who reads lots of files in the middle of the night? (00:00-05:00)")
    sql(f"""SELECT user, src_host, src_dept, count(*) AS file_reads,
                   round(sum(file_bytes) / 1e9, 2) AS gb_read,
                   concat_ws(',', sort_array(collect_set(file_share))) AS shares
            FROM {SILVER}
            WHERE event_type = 'file' AND file_action = 'READ' AND hour(event_time) < 5
            GROUP BY 1, 2, 3 ORDER BY file_reads DESC LIMIT 5""").show(truncate=False)

    section("A first look: where do failed VPN logins come from?")
    sql(f"""SELECT src_ip, src_internal, count(*) AS failures,
                   count(DISTINCT user) AS usernames_tried, min(event_time) AS first, max(event_time) AS last
            FROM {SILVER}
            WHERE event_type = 'auth' AND log_source = 'vpn-gw01' AND auth_outcome = 'FAILURE'
            GROUP BY 1, 2 ORDER BY failures DESC LIMIT 5""").show(truncate=False)

    print("These are hand-written queries over clean data. Stage 5 turns this into automatic,")
    print("baseline-driven detection that also catches the quiet attacks these queries miss.")
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
