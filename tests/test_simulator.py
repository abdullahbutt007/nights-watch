"""Stage 1 tests: the simulator is deterministic, realistic, honours its contracts and labels its attacks."""

from __future__ import annotations

import json
from collections import Counter
from datetime import datetime, timedelta
from itertools import pairwise

import pytest

from nightswatch.config import SCHEMA_FILES, load_config, load_schema_str
from nightswatch.simulator.attacks import AttackScheduler
from nightswatch.simulator.company import build_company, deterministic_public_ip
from nightswatch.simulator.engine import Simulation
from nightswatch.simulator.sinks import NullSink


class RecordingSink(NullSink):
    def __init__(self, topics):
        super().__init__(topics)
        self.sent, self.dlq, self.truth = [], [], []

    def _write(self, topic, key, value, stream):
        (self.truth if stream == "ground_truth" else self.sent).append((topic, key, value))

    def _write_dlq(self, ev, topic, error):
        self.dlq.append((topic, error))


@pytest.fixture
def cfg():
    return load_config()


def run(cfg, minutes, **kw):
    sink = RecordingSink(cfg["kafka"]["topics"])
    sim = Simulation(cfg, sink, truth_file=None, quiet=True, **kw)
    summary = sim.run(minutes, speed=0)
    return sim, sink, summary


def test_company_is_deterministic(cfg):
    a, b = build_company(cfg, 1), build_company(cfg, 1)
    assert [e.username for e in a.employees] == [e.username for e in b.employees]
    assert len(a.employees) == 200
    assert len({e.username for e in a.employees}) == 200, "usernames must be unique"
    assert len({e.ip for e in a.employees}) == 200, "IPs must be unique"


def test_public_ips_are_never_private():
    for i in range(500):
        first, second = map(int, deterministic_public_ip(f"x{i}").split(".")[:2])
        assert first != 10 and first != 127 and (first, second) != (192, 168)
        assert not (first == 172 and 16 <= second <= 31)


def test_schemas_match_contract_files():
    for name in SCHEMA_FILES.values():
        json.loads(load_schema_str(name))  # parses


def test_office_hours_are_busier_than_night(cfg):
    _, night, _ = run(cfg, 30, start="2026-12-08T02:00:00")
    _, day, _ = run(cfg, 30, start="2026-12-08T11:00:00")
    assert len(day.sent) > 20 * len(night.sent)


def test_chaos_rates_roughly_match_config(cfg):
    sim, sink, summary = run(cfg, 240, start="2026-12-08T09:00:00")
    total = len(sink.sent) + len(sink.dlq)
    assert 0.01 < summary["chaos"]["late"] / total < 0.03
    assert summary["chaos"]["malformed"] == len(sink.dlq) > 0
    ids = Counter(v["event_id"] for _, _, v in sink.sent)
    assert sum(1 for c in ids.values() if c > 1) == summary["chaos"]["duplicate"]


def test_valid_records_never_reach_the_dlq(cfg):
    cfg["chaos"]["malformed_fraction"] = 0.0
    _, sink, _ = run(cfg, 60, start="2026-12-08T10:00:00")
    assert sink.dlq == []


def test_late_events_arrive_out_of_order(cfg):
    _, sink, _ = run(cfg, 60, start="2026-12-08T10:00:00")
    stamps = [int(v["ts"]) for t, _, v in sink.sent if t == "nw.raw.network"]
    regressions = sum(1 for a, b in pairwise(stamps) if b < a - 60_000)
    assert regressions > 0, "some events should arrive more than a minute late"


@pytest.mark.parametrize("kind", ["brute_force", "insider_exfil", "lateral_movement", "dns_beaconing"])
def test_each_attack_type_runs_and_is_labelled(cfg, kind):
    cfg["attacks"]["per_sim_day"] = 0
    cfg["attacks"]["scripted"] = [{"type": kind, "at": "2026-12-08T10:05:00"}]
    _, sink, summary = run(cfg, 400, start="2026-12-08T10:00:00")
    assert len(sink.truth) == 1
    truth = sink.truth[0][2]
    assert truth["attack_type"] == kind
    assert truth["event_count"] > 0
    assert truth["end_ts_ms"] > truth["start_ts_ms"]
    assert truth["targets"]


def test_brute_force_produces_a_burst_of_vpn_failures(cfg):
    cfg["attacks"]["per_sim_day"] = 0
    cfg["attacks"]["scripted"] = [{"type": "brute_force", "at": "2026-12-08T03:00:00"}]
    _, sink, _ = run(cfg, 40, start="2026-12-08T02:55:00")
    attacker = sink.truth[0][2]["actor"]
    fails = [v for t, _, v in sink.sent if t == "nw.raw.auth" and v["src_ip"] == attacker and v["outcome"] == "FAILURE"]
    assert len(fails) >= 150


def test_random_attack_windows():
    mon_3am = datetime(2026, 12, 7, 3, 0)
    assert AttackScheduler.allowed("insider_exfil", mon_3am)
    assert not AttackScheduler.allowed("lateral_movement", mon_3am)
    assert AttackScheduler.allowed("lateral_movement", mon_3am + timedelta(hours=8))
    assert not AttackScheduler.allowed("lateral_movement", datetime(2026, 12, 12, 11, 0))  # Saturday


def test_avro_round_trip_with_mock_registry(cfg):
    """Serialise real records through the same Avro serializers the Kafka sink uses (no broker needed)."""
    pytest.importorskip("confluent_kafka.schema_registry")
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
    from confluent_kafka.serialization import MessageField, SerializationContext

    registry = SchemaRegistryClient.new_client({"url": "mock://nightswatch-test"})
    _, sink, _ = run(cfg, 20, start="2026-12-08T10:00:00")
    by_topic = {t: v for t, _, v in sink.sent}
    topics = cfg["kafka"]["topics"]
    for stream, schema in SCHEMA_FILES.items():
        if stream == "ground_truth":
            continue
        topic = topics[stream]
        ser = AvroSerializer(registry, load_schema_str(schema))
        de = AvroDeserializer(registry)
        ctx = SerializationContext(topic, MessageField.VALUE)
        assert de(ser(by_topic[topic], ctx), ctx) == by_topic[topic]
