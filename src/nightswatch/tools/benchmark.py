"""Benchmark the whole platform on this machine and write the results to docs/benchmarks.md.

make benchmark      (needs the batch stack: make batch or make airflow)

1. Simulator      events generated per second (one full simulated weekday, no Kafka)
2. Lake ingest    throughput of the last replay, read from Iceberg's own snapshot history
3. Queries        Trino latency and rows actually scanned: whole lake vs one day vs one device
4. dbt            the daily build Airflow runs (gold + the six detectors) for one day
5. Console API    response time and payload size per endpoint

Nothing here changes data: the dbt build re-runs one day, which is idempotent by design.
"""

from __future__ import annotations

import json
import os
import platform
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone

import yaml

from ..analytics.trino_client import connect
from ..config import PROJECT_ROOT

DAY = "2026-12-08"
OUT = PROJECT_ROOT / "docs" / "benchmarks.md"
RUNS = 5


def median_ms(samples: list[float]) -> float:
    return statistics.median(samples) * 1000


def fmt_n(x) -> str:
    return f"{x:,.0f}" if isinstance(x, int | float) else str(x)


def fmt_bytes(b: float) -> str:
    for unit, size in (("GB", 1e9), ("MB", 1e6), ("KB", 1e3)):
        if b >= size:
            return f"{b / size:.1f} {unit}"
    return f"{b:.0f} B"


def table(headers: list[str], rows: list[list]) -> str:
    lines = ["| " + " | ".join(headers) + " |", "|" + "|".join("---" for _ in headers) + "|"]
    lines += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(lines)


# ----------------------------------------------------------------------------- 1. simulator
def bench_simulator() -> dict:
    cmd = [
        sys.executable,
        "-m",
        "nightswatch.simulator",
        "--sink",
        "null",
        "--duration",
        "24h",
        "--speed",
        "0",
        "--scenario",
        "scenarios/demo_day2.yaml",
    ]
    t0 = time.perf_counter()
    out = subprocess.run(cmd, cwd=PROJECT_ROOT, capture_output=True, text=True, check=True).stdout
    wall = time.perf_counter() - t0
    summary = json.loads(out[out.index("{") :])
    events = sum(v for k, v in summary["counts"].items() if k in ("auth", "network", "dns", "file"))
    return {
        "events": events,
        "seconds": summary["real_seconds"],
        "wall": wall,
        "rate": events / summary["real_seconds"],
    }


# ----------------------------------------------------------------------------- 2. lake ingest
def bench_ingest(cur) -> list[dict]:
    """Records per second while the last replay was landing, from each table's snapshot log.

    Only data commits count (append/overwrite); compaction ('replace') and deletes don't add rows.
    Throughput = rows added / time from the first to the last data commit, plus one commit interval
    (the first batch was already being collected for up to a minute before it committed).
    """
    results = []
    for schema, table_name in [("bronze", "raw_events"), ("silver", "events")]:
        cur.execute(
            f"SELECT committed_at, operation, summary['added-records'] AS added "
            f'FROM lake.{schema}."{table_name}$snapshots" ORDER BY committed_at'
        )
        commits = [r for r in cur.fetchall() if r[1] in ("append", "overwrite") and r[2]]
        if len(commits) < 2:
            continue
        rows = sum(int(r[2]) for r in commits)
        span = (commits[-1][0] - commits[0][0]).total_seconds() + 60
        results.append(
            {
                "table": f"{schema}.{table_name}",
                "rows": rows,
                "commits": len(commits),
                "seconds": span,
                "rate": rows / span,
            }
        )
    return results


# ----------------------------------------------------------------------------- 3. queries
QUERIES = [
    ("Count every event", "SELECT count(*) FROM lake.silver.events"),
    (
        "Aggregate all 9 days (full scan)",
        "SELECT event_type, count(*), sum(bytes_out) FROM lake.silver.events GROUP BY 1",
    ),
    (
        "Aggregate one day (partition pruning)",
        "SELECT event_type, count(*), sum(bytes_out) FROM lake.silver.events "
        f"WHERE event_time >= TIMESTAMP '{DAY} 00:00:00' "
        f"AND event_time < TIMESTAMP '{DAY} 00:00:00' + INTERVAL '1' DAY "
        "GROUP BY 1",
    ),
    (
        "One device, one hour (alert evidence)",
        "SELECT * FROM lake.silver.events WHERE src_host = 'FIN-L016' "
        "AND event_time >= TIMESTAMP '2026-12-07 10:00:00' AND event_time < TIMESTAMP '2026-12-07 11:00:00'",
    ),
    ("Read every alert (gold)", "SELECT * FROM lake.detections.alerts"),
]


def bench_queries(cur) -> list[dict]:
    results = []
    for name, sql in QUERIES:
        cur.execute(sql)  # warm-up: metadata and file footers cached, like a real dashboard
        cur.fetchall()
        times, scanned = [], 0
        for _ in range(RUNS):
            t0 = time.perf_counter()
            cur.execute(sql)
            cur.fetchall()
            times.append(time.perf_counter() - t0)
            scanned = (cur.stats or {}).get("processedRows", 0)
        results.append({"query": name, "ms": median_ms(times), "best_ms": min(times) * 1000, "rows_scanned": scanned})
    return results


# ----------------------------------------------------------------------------- 4. dbt
def bench_dbt() -> dict:
    dbt = PROJECT_ROOT / ".venv" / "bin" / "dbt"
    cmd = [
        str(dbt),
        "build",
        "--profiles-dir",
        ".",
        "--vars",
        json.dumps({"run_date": DAY}),
        "--exclude",
        "resource_type:seed",
        "tag:evaluation",
    ]
    t0 = time.perf_counter()
    proc = subprocess.run(cmd, cwd=PROJECT_ROOT / "dbt", capture_output=True, text=True)
    wall = time.perf_counter() - t0
    if proc.returncode != 0:
        raise SystemExit(f"dbt build failed:\n{proc.stdout[-2000:]}")
    results = json.loads((PROJECT_ROOT / "dbt" / "target" / "run_results.json").read_text())["results"]
    models = sorted(
        ((r["unique_id"].split(".")[-1], r["execution_time"]) for r in results if r["unique_id"].startswith("model.")),
        key=lambda x: -x[1],
    )
    tests = [r for r in results if r["unique_id"].startswith("test.")]
    return {
        "wall": wall,
        "nodes": len(results),
        "models": models,
        "tests": len(tests),
        "test_seconds": sum(r["execution_time"] for r in tests),
    }


# ----------------------------------------------------------------------------- 5. console API
def bench_api() -> list[dict]:
    from fastapi.testclient import TestClient

    from ..console import queries as q
    from ..console.api import app

    client = TestClient(app)
    first_alert = q.alerts()[0]["alert_id"]
    endpoints = [
        ("/api/summary", "headline numbers"),
        ("/api/alerts", "alert feed"),
        (f"/api/alerts/{first_alert}", "alert drawer (evidence from silver)"),
        (f"/api/replay/{DAY}", "replay: a whole day, minute by minute"),
        ("/api/lateral", "lateral movement graphs"),
        ("/api/heatmap", "heatmap: every device x hour"),
        ("/api/pipeline", "pipeline health"),
    ]
    results = []
    for path, what in endpoints:
        client.get(path)  # warm-up
        times, size = [], 0
        for _ in range(RUNS):
            t0 = time.perf_counter()
            r = client.get(path, headers={"Accept-Encoding": "identity"})
            times.append(time.perf_counter() - t0)
            size = len(r.content)
        results.append(
            {"endpoint": path.replace(first_alert, "{id}"), "what": what, "ms": median_ms(times), "bytes": size}
        )
    return results


# ----------------------------------------------------------------------------- report
def main() -> int:
    started = datetime.now(timezone.utc)
    print("1/5 simulator...", flush=True)
    sim = bench_simulator()
    conn = connect()
    cur = conn.cursor()
    print("2/5 lake ingest (Iceberg snapshot history)...", flush=True)
    ingest = bench_ingest(cur)
    print(f"3/5 queries ({RUNS} runs each)...", flush=True)
    queries = bench_queries(cur)
    print(f"4/5 dbt daily build for {DAY}...", flush=True)
    dbt = bench_dbt()
    print(f"5/5 console API ({RUNS} runs each)...", flush=True)
    api = bench_api()

    lake_cfg = yaml.safe_load((PROJECT_ROOT / "config" / "pipeline.yaml").read_text())["lake"]
    lake_cap = int(lake_cfg["max_offsets_per_trigger"])
    lake_trigger = str(lake_cfg.get("trigger", "60 seconds"))
    ceiling = lake_cap / float(lake_trigger.split()[0])
    machine = platform.machine()
    mac = platform.mac_ver()[0]
    env = f"{'macOS ' + mac if mac else platform.system()} on {machine}, {os.cpu_count()} cores · {started:%d %b %Y}"
    md = [
        "# Benchmarks",
        "",
        f"Measured with `make benchmark` · {env}.",
        "Everything runs locally in Docker (Spark `local[4]`, Trino with a 2 GB limit).",
        "",
        "## Simulator",
        "",
        table(
            ["Generated", "Time", "Rate"],
            [
                [
                    f"{fmt_n(sim['events'])} events (one simulated weekday)",
                    f"{sim['seconds']:.1f} s",
                    f"**{fmt_n(sim['rate'])} events/s**",
                ]
            ],
        ),
        "",
        "## Lake ingest (the last replay, from Iceberg's snapshot history)",
        "",
        table(
            ["Table", "Rows landed", "Commits", "Time", "Throughput"],
            [
                [
                    f"`lake.{r['table']}`",
                    fmt_n(r["rows"]),
                    r["commits"],
                    f"{r['seconds'] / 60:.1f} min",
                    f"**{fmt_n(r['rate'])} rows/s**",
                ]
                for r in ingest
            ],
        )
        if ingest
        else "_No replay found in the snapshot history (snapshots older than 7 days are expired)._",
        "",
        f"Configured ceiling: {fmt_n(lake_cap)} rows per {lake_trigger} commit = **{fmt_n(ceiling)} rows/s**. "
        "A replay landing at that rate means the writers kept pace with their cap the whole time: the limit is "
        "configuration (one line in `config/pipeline.yaml`), not the machine.",
        "",
        f"## Queries through Trino (median of {RUNS}, after one warm-up)",
        "",
        table(
            ["Query", "Median", "Best", "Rows scanned"],
            [
                [q["query"], f"**{q['ms']:.0f} ms**", f"{q['best_ms']:.0f} ms", fmt_n(q["rows_scanned"])]
                for q in queries
            ],
        ),
        "",
        "Rows scanned is what Trino actually read: one day reads a fraction of the lake because silver is partitioned "
        "by day, and Iceberg skips files whose min/max stats can't match. A single device's hour still reads most of "
        "its day: within a day, files aren't sorted by device or time, so their stats can't rule anything out. "
        "The next optimisation is an Iceberg sort order on `(src_host, event_time)` with smaller row groups.",
        "",
        f"## dbt: the daily build Airflow runs ({DAY})",
        "",
        f"**{dbt['wall']:.1f} s** end to end for {dbt['nodes']} nodes: {len(dbt['models'])} models and "
        f"{dbt['tests']} tests ({dbt['test_seconds']:.1f} s of testing). Slowest models:",
        "",
        table(["Model", "Seconds"], [[f"`{m}`", f"{s:.1f}"] for m, s in dbt["models"][:5]]),
        "",
        f"## Console API (median of {RUNS}, includes the Trino round trip)",
        "",
        table(
            ["Endpoint", "What", "Median", "Payload"],
            [[f"`{a['endpoint']}`", a["what"], f"**{a['ms']:.0f} ms**", fmt_bytes(a["bytes"])] for a in api],
        ),
        "",
        "Payloads are uncompressed JSON; the API gzips anything over 1 KB on the wire.",
        "",
    ]
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text("\n".join(md))
    print("\n".join(md))
    print(f"\nWritten to {OUT.relative_to(PROJECT_ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
