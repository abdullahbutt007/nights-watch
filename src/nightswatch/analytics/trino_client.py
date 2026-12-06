"""Small helpers around the Trino Python client (the same driver dbt-trino uses)."""

from __future__ import annotations

import time
from typing import Any

import yaml

from ..config import PROJECT_ROOT


def trino_settings() -> dict:
    with open(PROJECT_ROOT / "config" / "analytics.yaml", encoding="utf-8") as fh:
        return yaml.safe_load(fh)["trino"]


def connect(retries: int = 30):
    """Connect, waiting for the coordinator (it takes ~20 s to start)."""
    import trino

    s = trino_settings()
    last = None
    for _ in range(retries):
        try:
            conn = trino.dbapi.connect(host=s["host"], port=s["port"], user=s["user"], catalog=s["catalog"])
            conn.cursor().execute("SELECT 1").fetchall()
            return conn
        except Exception as exc:  # noqa: BLE001 - not ready yet
            last = exc
            time.sleep(2)
    raise SystemExit(f"Trino not reachable at {s['host']}:{s['port']} ({last}). Try: make batch")


def query(conn, sql: str) -> tuple[list[str], list[tuple[Any, ...]]]:
    cur = conn.cursor()
    cur.execute(sql)
    rows = cur.fetchall()
    return [d[0] for d in cur.description], rows


def render(columns: list[str], rows: list[tuple], max_rows: int = 100) -> str:
    """Plain-text table, like Spark's show()."""
    shown = [tuple("" if v is None else str(v) for v in r) for r in rows[:max_rows]]
    widths = [max(len(c), *(len(r[i]) for r in shown)) if shown else len(c) for i, c in enumerate(columns)]
    line = "+" + "+".join("-" * (w + 2) for w in widths) + "+"
    fmt = "| " + " | ".join(f"{{:<{w}}}" for w in widths) + " |"
    out = [line, fmt.format(*columns), line, *(fmt.format(*r) for r in shown), line]
    if len(rows) > max_rows:
        out.append(f"({len(rows) - max_rows} more rows)")
    return "\n".join(out)
