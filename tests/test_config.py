"""Pipeline config consistency: catches throughput mistakes before a replay does."""

import re

import yaml

from nightswatch.config import PROJECT_ROOT


def _seconds(trigger: str) -> float:
    n, unit = re.fullmatch(r"(\d+)\s*(second|minute)s?", trigger.strip()).groups()
    return float(n) * (60 if unit == "minute" else 1)


def _pipeline() -> dict:
    return yaml.safe_load((PROJECT_ROOT / "config" / "pipeline.yaml").read_text())


def test_quarantine_query_keeps_pace_with_the_clean_stream():
    # Both read every raw event. Throughput = cap per batch / trigger interval. When the quarantine
    # query had the clean query's cap but a 12x slower trigger, a 9-day replay took 33 min to drain.
    cfg = _pipeline()
    p, cap = cfg["processing"], cfg["kafka"]["max_offsets_per_trigger"]
    clean = cap / _seconds(p["trigger"])
    quarantine = p.get("quarantine_max_offsets_per_trigger", cap) / _seconds(p["quarantine_trigger"])
    assert quarantine >= clean


def test_lake_writer_cap_exceeds_live_traffic():
    # One lake batch a minute: its cap IS the lake's maximum throughput (~140k events/min at peak).
    lake = _pipeline()["lake"]
    assert lake["max_offsets_per_trigger"] / _seconds(lake["trigger"]) * 60 > 140_000
