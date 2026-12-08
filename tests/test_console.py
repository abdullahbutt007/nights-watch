"""The console API: safe SQL, validated inputs, the right evidence per detector, compact payloads.

Runs without Trino: the query layer is stubbed.
"""

from datetime import date, datetime, timedelta, timezone

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")

from fastapi.testclient import TestClient  # noqa: E402

from nightswatch.console import api  # noqa: E402
from nightswatch.console import queries as q  # noqa: E402

T0 = datetime(2026, 12, 7, 10, 30, tzinfo=timezone.utc)
ALERT = {
    "alert_id": "ABCDEF0123456789ABCDEF0123456789",
    "detector": "lateral_movement",
    "severity": "critical",
    "severity_rank": 4,
    "event_date": date(2026, 12, 7),
    "entity_type": "device",
    "entity": "FIN-L016",
    "device": "FIN-L016",
    "username": None,
    "src_ip": None,
    "remote": None,
    "first_seen": T0,
    "detected_at": T0 + timedelta(seconds=7),
    "last_seen": T0 + timedelta(minutes=26),
    "observed": 7.0,
    "expected": 0.0,
    "summary": "FIN-L016 reached 7 machines on admin ports",
}


@pytest.fixture
def client(monkeypatch):
    seen: list[str] = []

    def fake(sql: str):
        seen.append(sql)
        if "FROM lake.detections.alerts WHERE alert_id" in sql:
            return [dict(ALERT)]
        if "FROM lake.detections.alerts" in sql:
            return [dict(ALERT)]
        if "date_trunc('minute'" in sql:
            return [{"minute": T0, "events": 3}]
        if "coalesce(e.dst_host, e.dst_ip) AS destination" in sql:
            return [{"destination": "FS01", "attempts": 6, "refused": 4, "first_at": T0, "ports": "135, 445"}]
        if "auth_method = 'ntlm' GROUP BY" in sql:
            return [{"destination": "FS01", "failed": 1, "succeeded": 1}]
        if "training_admin_pairs" in sql:
            return [{"destination": "BASTION01"}]
        if "lake.reference.assets" in sql and "device_hourly_activity" not in sql:
            return [{"hostname": "FS01", "asset_type": "server", "dept": "IT"}]
        if "FROM lake.silver.events WHERE" in sql:
            return [{"event_time": T0, "event_type": "network", "dst_port": 445}]
        return []

    monkeypatch.setattr(q, "_query", fake)
    c = TestClient(api.app)
    c.seen = seen
    return c


def test_lit_quotes_values_read_from_the_lake():
    assert q.lit("o'brien") == "'o''brien'"
    assert q.lit(None) == "NULL" and q.lit(3) == "3"


def test_ids_and_days_are_validated_before_any_sql(client):
    assert client.get("/api/alerts/not-an-id';DROP").status_code in (400, 404)
    assert client.get("/api/replay/2026-12-08'; DROP TABLE x --").status_code in (400, 404)
    assert client.get("/api/replay/2026-13-45").status_code == 400
    assert not any("DROP" in s for s in client.seen)


def test_alert_detail_returns_evidence_and_a_graph_for_lateral_movement(client):
    r = client.get(f"/api/alerts/{ALERT['alert_id']}")
    assert r.status_code == 200
    body = r.json()
    assert body["alert"]["entity"] == "FIN-L016" and body["total"] == 3
    probed = body["graph"]["probed"][0]
    assert probed["successful_logins"] == 1 and probed["asset_type"] == "server" and probed["new"] is True
    assert body["graph"]["usual"] == [{"name": "BASTION01", "asset_type": None, "dept": None}]
    evidence_sql = next(s for s in client.seen if "ORDER BY event_time LIMIT" in s)
    assert "dst_port IN (22, 135, 445, 3389)" in evidence_sql and "src_host = 'FIN-L016'" in evidence_sql


@pytest.mark.parametrize(
    ("detector", "expect"),
    [
        ("password_spray", "event_type = 'auth' AND src_ip = '1.2.3.4'"),
        ("exfiltration", "bytes_out >= 1000000"),
        ("unusual_share_access", "\"user\" = 'o''brien'"),
        ("dns_beaconing", "dns_query LIKE '%.evil-42.net'"),
        ("behaviour_anomaly", "src_host = 'FIN-L016'"),
    ],
)
def test_evidence_filter_per_detector(detector, expect):
    a = {**ALERT, "detector": detector, "src_ip": "1.2.3.4", "username": "o'brien", "remote": "evil-42.net"}
    assert expect in q.evidence_filter(a)


def test_heatmap_is_sent_as_compact_triples(monkeypatch):
    rows = [
        {"src_host": "FIN-L016", "hour_start": T0, "events": 5, "dept": "FIN", "asset_type": "laptop"},
        {
            "src_host": "ENG-L001",
            "hour_start": T0 + timedelta(hours=2),
            "events": 9,
            "dept": "ENG",
            "asset_type": "laptop",
        },
    ]
    monkeypatch.setattr(q, "_query", lambda sql: rows)
    h = q.heatmap()
    assert h["hours"] == 3 and [d["name"] for d in h["devices"]] == ["ENG-L001", "FIN-L016"]
    assert sorted(h["cells"]) == [[0, 1, 5], [2, 0, 9]]


def test_missing_tables_read_as_empty(monkeypatch):
    def boom(sql):
        raise RuntimeError("line 1:15: Table 'lake.evaluation.scorecard' does not exist")

    monkeypatch.setattr(q, "_query", boom)
    assert q.scorecard() is None and q.attacks() == []


def test_the_app_is_served_with_its_vendored_charts(client):
    page = client.get("/").text
    assert "/static/app.js" in page and "/static/vendor/echarts.min.js" in page
    assert client.get("/static/vendor/echarts.min.js").status_code == 200
