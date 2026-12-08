"""Every query the console runs, in one place: plain SQL against the lakehouse through Trino.

Each function returns rows as a list of dicts. A table that doesn't exist yet (the scorecard before
`make score`, say) comes back as an empty list instead of an error. Anything interpolated into SQL
is either validated (days, ids) or a value read back from the lake and quoted with `lit()`.
"""

from __future__ import annotations

import re
import threading
from datetime import date, datetime, timedelta
from typing import Any

from ..analytics.trino_client import connect

# FastAPI serves requests on a thread pool and the browser fires several at once, so each thread
# gets its own Trino connection rather than sharing one.
_local = threading.local()

ADMIN_PORTS = "(22, 135, 445, 3389)"


def _query(sql: str) -> list[dict[str, Any]]:
    if getattr(_local, "conn", None) is None:
        _local.conn = connect(retries=3)
    cur = _local.conn.cursor()
    cur.execute(sql)
    rows = cur.fetchall()
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r, strict=True)) for r in rows]


def query(sql: str) -> list[dict[str, Any]]:
    try:
        return _query(sql)
    except Exception as exc:  # noqa: BLE001 - a missing table shouldn't take the console down
        msg = str(exc)
        if "does not exist" in msg or "not found" in msg.lower() or "Catalog Error" in msg:
            return []
        raise


# ----------------------------------------------------------------------------- safe SQL literals
def lit(value: Any) -> str:
    """A SQL literal for a value read from the lake (strings quoted, quotes doubled)."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int | float):
        return repr(value)
    return "'" + str(value).replace("'", "''") + "'"


def ts(value: datetime) -> str:
    """A timestamp literal (UTC wall time, compared against the lake's UTC instants)."""
    return f"TIMESTAMP '{value.strftime('%Y-%m-%d %H:%M:%S')}'"


DAY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
ID_RE = re.compile(r"^[0-9A-Fa-f]{16,128}$")


def day(value: str) -> str:
    if not DAY_RE.match(value or ""):
        raise ValueError(f"expected YYYY-MM-DD, got {value!r}")
    return date.fromisoformat(value).isoformat()


# ----------------------------------------------------------------------------- headline + alerts
def scorecard() -> dict | None:
    rows = query("SELECT * FROM lake.evaluation.scorecard")
    return rows[0] if rows else None


def counts() -> dict:
    def one(sql: str) -> Any:
        rows = query(sql)
        return next(iter(rows[0].values())) if rows else None

    totals = query(
        "SELECT count(*) AS events, min(event_time) AS first_event, max(event_time) AS last_event "
        "FROM lake.silver.events"
    )
    return {
        **(totals[0] if totals else {}),
        "bronze": one("SELECT count(*) AS n FROM lake.bronze.raw_events"),
        "dlq": one("SELECT count(*) AS n FROM lake.bronze.raw_events WHERE topic = 'nw.dlq'"),
        "quarantined": one("SELECT count(*) AS n FROM lake.silver.quarantine"),
    }


def alerts() -> list[dict]:
    rows = query(
        "SELECT alert_id, detector, severity, severity_rank, event_date, entity_type, entity, device, username, "
        "src_ip, remote, first_seen, detected_at, last_seen, observed, expected, summary "
        "FROM lake.detections.alerts ORDER BY severity_rank DESC, detected_at"
    )
    matched = {
        m["alert_id"]: m["attack_id"] for m in query("SELECT alert_id, attack_id FROM lake.evaluation.alert_matches")
    }
    for r in rows:
        r["attack_id"] = matched.get(r["alert_id"])
    return rows


def alert(alert_id: str) -> dict | None:
    if not ID_RE.match(alert_id or ""):
        raise ValueError("bad alert id")
    rows = query(f"SELECT * FROM lake.detections.alerts WHERE alert_id = {lit(alert_id)}")
    return rows[0] if rows else None


def attacks() -> list[dict]:
    return query(
        "SELECT attack_id, attack_type, description, start_time, end_time, attack_events, detected, alerts, "
        "detectors, top_severity, minutes_to_detect FROM lake.evaluation.attack_detection ORDER BY start_time"
    )


def alert_matches() -> list[dict]:
    return query("SELECT alert_id, attack_id, detector, detected_at FROM lake.evaluation.alert_matches")


def detectors() -> list[dict]:
    return query(
        "SELECT detector, alerts, true_alerts, false_alerts, precision, attacks_caught, false_alerts_per_day "
        "FROM lake.evaluation.detector_scorecard ORDER BY detector"
    )


# ----------------------------------------------------------------------------- evidence
EVIDENCE_COLUMNS = (
    'event_time, event_type, log_source, src_ip, src_host, "user" AS username, dst_ip, dst_host, dst_port, '
    "dst_internal, app_protocol, bytes_out, bytes_in, auth_method, auth_outcome, failure_reason, "
    "dns_query, dns_qtype, dns_rcode, dns_answer, file_share, file_path, file_action, file_bytes"
)


def evidence_filter(a: dict) -> str:
    """Which silver rows are the evidence behind an alert: same entity, same kind of activity."""
    d = a["detector"]
    if d == "password_spray":
        return f"event_type = 'auth' AND src_ip = {lit(a['src_ip'] or a['entity'])}"
    if d == "exfiltration":
        return (
            f"src_host = {lit(a['device'])} AND ((event_type = 'network' AND NOT dst_internal AND bytes_out >= 1000000)"
            f" OR (event_type = 'dns' AND dns_query = {lit(a['remote'])}))"
        )
    if d == "unusual_share_access":
        return f"event_type = 'file' AND \"user\" = {lit(a['username'])}"
    if d == "lateral_movement":
        return (
            f"src_host = {lit(a['device'])} AND ((event_type = 'network' AND dst_internal "
            f"AND dst_port IN {ADMIN_PORTS}) OR (event_type = 'auth' AND auth_method = 'ntlm'))"
        )
    if d == "dns_beaconing":
        return f"src_host = {lit(a['device'])} AND event_type = 'dns' AND dns_query LIKE {lit('%.' + str(a['remote']))}"
    return f"src_host = {lit(a['device'] or a['entity'])}"  # behaviour_anomaly: everything the device did that hour


def evidence(a: dict, limit: int = 400) -> dict:
    lo, hi = a["first_seen"] - timedelta(minutes=2), a["last_seen"] + timedelta(minutes=2)
    where = f"event_time >= {ts(lo)} AND event_time <= {ts(hi)} AND ({evidence_filter(a)})"
    events = query(
        f"SELECT {EVIDENCE_COLUMNS} FROM lake.silver.events WHERE {where} ORDER BY event_time LIMIT {int(limit)}"
    )
    per_minute = query(
        f"SELECT date_trunc('minute', event_time) AS minute, count(*) AS events FROM lake.silver.events "
        f"WHERE {where} GROUP BY 1 ORDER BY 1"
    )
    total = sum(r["events"] for r in per_minute)
    return {"events": events, "per_minute": per_minute, "total": total, "truncated": total > len(events)}


# ----------------------------------------------------------------------------- lateral movement graph
def lateral_graph(a: dict) -> dict:
    lo, hi = a["first_seen"] - timedelta(minutes=2), a["last_seen"] + timedelta(minutes=2)
    window = f"event_time >= {ts(lo)} AND event_time <= {ts(hi)} AND src_host = {lit(a['device'])}"
    probes = query(
        "SELECT coalesce(e.dst_host, e.dst_ip) AS destination, count(*) AS attempts, "
        "count_if(e.bytes_in = 0) AS refused, min(e.event_time) AS first_at, "
        "array_join(array_sort(array_agg(DISTINCT cast(e.dst_port AS varchar))), ', ') AS ports "
        f"FROM lake.silver.events e WHERE {window} AND e.event_type = 'network' AND e.dst_internal "
        f"AND e.dst_port IN {ADMIN_PORTS} GROUP BY 1"
    )
    logins = {
        r["destination"]: r
        for r in query(
            "SELECT dst_host AS destination, count_if(auth_outcome = 'FAILURE') AS failed, "
            "count_if(auth_outcome = 'SUCCESS') AS succeeded "
            f"FROM lake.silver.events WHERE {window} AND event_type = 'auth' AND auth_method = 'ntlm' GROUP BY 1"
        )
    }
    usual = {
        r["destination"]
        for r in query(
            f"SELECT destination FROM lake.detections.training_admin_pairs WHERE src_host = {lit(a['device'])}"
        )
    }
    kinds = {r["hostname"]: r for r in query("SELECT hostname, asset_type, dept FROM lake.reference.assets")}

    def kind(host: str) -> dict:
        k = kinds.get(host, {})
        return {"asset_type": k.get("asset_type"), "dept": k.get("dept")}

    return {
        "device": a["device"],
        "source": {"name": a["device"], **kind(a["device"])},
        "probed": [
            {
                **p,
                **kind(p["destination"]),
                "failed_logins": logins.get(p["destination"], {}).get("failed", 0),
                "successful_logins": logins.get(p["destination"], {}).get("succeeded", 0),
                "new": p["destination"] not in usual,
            }
            for p in probes
        ],
        "usual": [{"name": u, **kind(u)} for u in sorted(usual)],
    }


# ----------------------------------------------------------------------------- replay, heatmap, pipeline
def replay(for_day: str) -> dict:
    d = day(for_day)
    span = f"event_time >= TIMESTAMP '{d} 00:00:00' AND event_time < TIMESTAMP '{d} 00:00:00' + INTERVAL '1' DAY"
    per_minute = query(
        f"SELECT date_trunc('minute', event_time) AS minute, event_type, count(*) AS events "
        f"FROM lake.silver.events WHERE {span} GROUP BY 1, 2 ORDER BY 1"
    )
    attacks_today = [r for r in attacks() if r["start_time"] is not None and r["start_time"].date().isoformat() == d]
    alerts_today = [r for r in alerts() if r["event_date"] is not None and str(r["event_date"]) == d]
    return {"day": d, "per_minute": per_minute, "attacks": attacks_today, "alerts": alerts_today}


def heatmap() -> dict:
    """Device x hour activity for every day in the lake, as compact [hour_index, device_index, events]
    triples (devices grouped by department) - ~46k cells, so keys and timestamps aren't repeated."""
    rows = query(
        "SELECT h.src_host, h.hour_start, h.events, coalesce(a.dept, 'other') AS dept, a.asset_type "
        "FROM lake.gold.device_hourly_activity h LEFT JOIN lake.reference.assets a ON a.hostname = h.src_host "
        "WHERE h.events > 0"
    )
    if not rows:
        return {"devices": [], "start": None, "hours": 0, "cells": []}
    devices = sorted({(r["dept"], r["src_host"], r["asset_type"]) for r in rows})
    index = {name: i for i, (_, name, _) in enumerate(devices)}
    start = min(r["hour_start"] for r in rows)
    hours = int((max(r["hour_start"] for r in rows) - start).total_seconds() // 3600) + 1
    cells = [
        [int((r["hour_start"] - start).total_seconds() // 3600), index[r["src_host"]], int(r["events"])] for r in rows
    ]
    return {
        "devices": [{"name": n, "dept": d, "asset_type": t} for d, n, t in devices],
        "start": start,
        "hours": hours,
        "cells": cells,
    }


def pipeline() -> dict:
    volume = query(
        "SELECT date_trunc('hour', event_time) AS hour, event_type, count(*) AS events "
        "FROM lake.silver.events GROUP BY 1, 2 ORDER BY 1"
    )
    versions = query(
        "SELECT date_trunc('hour', event_time) AS hour, count_if(app_protocol IS NULL) AS v1, "
        "count_if(app_protocol IS NOT NULL) AS v2 FROM lake.silver.events "
        "WHERE event_type = 'network' AND event_time >= TIMESTAMP '2026-12-08 00:00:00' "
        "AND event_time < TIMESTAMP '2026-12-09 00:00:00' GROUP BY 1 ORDER BY 1"
    )
    storage = []
    for schema, table in [("bronze", "raw_events"), ("silver", "events"), ("silver", "quarantine")]:
        files = query(
            "SELECT count(*) AS data_files, coalesce(sum(file_size_in_bytes), 0) AS bytes "
            f'FROM lake.{schema}."{table}$files"'
        )
        snaps = query(f'SELECT count(*) AS snapshots FROM lake.{schema}."{table}$snapshots"')
        if files and snaps:
            storage.append({"table": f"{schema}.{table}", **files[0], **snaps[0]})
    return {"volume": volume, "versions": versions, "storage": storage, "counts": counts()}
