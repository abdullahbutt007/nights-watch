"""Stage 1 tests: the simulator is deterministic, realistic, honours its contracts and labels its attacks."""

from __future__ import annotations

import json
from collections import Counter
from datetime import datetime, timedelta
from itertools import pairwise

import pytest

from nightswatch.config import SCHEMA_FILES, SCHEMA_VERSIONS, load_config, load_schema_str
from nightswatch.simulator.attacks import AttackScheduler
from nightswatch.simulator.company import build_company, deterministic_public_ip
from nightswatch.simulator.engine import Simulation
from nightswatch.simulator.sinks import NullSink


class RecordingSink(NullSink):
    def __init__(self, topics):
        super().__init__(topics)
        self.sent, self.dlq, self.truth = [], [], []

    def _write(self, topic, key, value, stream, schema=None):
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


def _seconds(ts: str) -> float:
    """Any of the sources' timestamp formats, as seconds (the year-less syslog one assumes 2026)."""
    if ts.isdigit():
        return int(ts) / 1000
    try:
        return datetime.fromisoformat(ts).replace(tzinfo=None).timestamp()
    except ValueError:
        return datetime.strptime(f"2026 {ts}", "%Y %b %d %H:%M:%S").timestamp()


def _attack_events(cfg, kind, minutes=90, start="2026-12-08T02:55:00", at="2026-12-08T03:00:00"):
    cfg["attacks"]["per_sim_day"] = 0
    cfg["attacks"]["scripted"] = [{"type": kind, "at": at}]
    _, sink, _ = run(cfg, minutes, start=start)
    return sink, sink.truth[0][2]


def test_password_spray_is_low_and_slow(cfg):
    sink, truth = _attack_events(cfg, "brute_force")
    fails = [
        v for t, _, v in sink.sent if t == "nw.raw.auth" and v["src_ip"] == truth["actor"] and v["outcome"] == "FAILURE"
    ]
    per_minute = Counter(int(_seconds(v["ts"]) // 60) for v in fails)
    assert len(fails) >= 20, "still a real attack"
    assert max(per_minute.values()) <= 4, "never more than a few guesses a minute"
    assert len({v["user"].lower() for v in fails}) >= 3, "sprayed across several accounts"


def test_insider_moves_modest_volumes_and_touches_one_foreign_share(cfg):
    sink, truth = _attack_events(cfg, "insider_exfil", minutes=120)
    uploads = [v for t, _, v in sink.sent if t == "nw.raw.network" and v["dst_ip"] in truth["targets"]]
    assert 2 <= len(uploads) <= 20
    assert all(v["bytes_out"] <= 60_000_000 for v in uploads), "no single giant upload"
    assert len([t for t in truth["targets"] if t.startswith("share:")]) == 1


def test_lateral_movement_probes_a_short_hit_list(cfg):
    _, truth = _attack_events(cfg, "lateral_movement", start="2026-12-08T10:00:00", at="2026-12-08T10:05:00")
    assert 7 <= len(truth["targets"]) <= 11, "a short list, not a sweep of the network"


def test_beacon_has_a_jittered_rhythm_of_minutes(cfg):
    sink, truth = _attack_events(
        cfg, "dns_beaconing", minutes=300, start="2026-12-08T09:00:00", at="2026-12-08T09:05:00"
    )
    domain = next(t for t in truth["targets"] if t.endswith(".net"))
    stamps = sorted(_seconds(v["ts"]) for t, _, v in sink.sent if t == "nw.raw.dns" and v["query"].endswith(domain))
    gaps = [b - a for a, b in pairwise(stamps)]
    assert len(stamps) >= 20
    assert min(gaps) >= 80 and max(gaps) <= 400, "every couple of minutes, never a flood"
    assert len(set(gaps)) > len(gaps) // 2, "jittered, not a metronome"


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
    for stream, versions in SCHEMA_VERSIONS.items():
        if stream == "ground_truth":
            continue
        topic = topics[stream]
        ser = AvroSerializer(registry, load_schema_str(versions[0]))  # no upgrade configured: all v1
        de = AvroDeserializer(registry)
        ctx = SerializationContext(topic, MessageField.VALUE)
        assert de(ser(by_topic[topic], ctx), ctx) == by_topic[topic]


# ---------------------------------------------------------------- Stage 3: schema evolution
class SchemaRecordingSink(NullSink):
    def __init__(self, topics):
        super().__init__(topics)
        self.records = []  # (schema name, value)

    def _write(self, topic, key, value, stream, schema=None):
        self.records.append((schema, value))


def test_firewall_upgrade_switches_network_contract_at_the_configured_time(cfg):
    cfg["attacks"]["per_sim_day"] = 0
    cfg["chaos"].update(late_fraction=0, duplicate_fraction=0, malformed_fraction=0)
    cfg["contracts"] = {"network_flow_v2_from": "2026-12-08T10:10:00"}
    sink = SchemaRecordingSink(cfg["kafka"]["topics"])
    Simulation(cfg, sink, truth_file=None, quiet=True, start="2026-12-08T10:00:00").run(20, speed=0)
    upgrade_ms = int(datetime(2026, 12, 8, 10, 10).timestamp() * 1000)
    network = [(s, v) for s, v in sink.records if s and s.startswith("network_flow")]
    v1 = [v for s, v in network if s == "network_flow"]
    v2 = [v for s, v in network if s == "network_flow_v2"]
    assert v1 and v2
    assert all("app_protocol" not in v and int(v["ts"]) < upgrade_ms for v in v1)
    assert all(v["app_protocol"] and int(v["ts"]) >= upgrade_ms for v in v2)
    assert {v["app_protocol"] for v in v2} >= {"https", "snmp"}
    assert sink.counts["schema:network_flow"] == len(v1) and sink.counts["schema:network_flow_v2"] == len(v2)


def test_without_an_upgrade_the_firewall_stays_on_v1(cfg):
    sink = SchemaRecordingSink(cfg["kafka"]["topics"])
    Simulation(cfg, sink, truth_file=None, quiet=True, start="2026-12-08T10:00:00").run(5, speed=0)
    assert {s for s, _ in sink.records if s and s.startswith("network")} == {"network_flow"}


def test_every_contract_version_round_trips_through_a_registry(cfg):
    pytest.importorskip("confluent_kafka.schema_registry")
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
    from confluent_kafka.serialization import MessageField, SerializationContext

    from nightswatch.config import SCHEMA_VERSIONS

    cfg["contracts"] = {"network_flow_v2_from": "2026-12-08T10:03:00"}
    sink = SchemaRecordingSink(cfg["kafka"]["topics"])
    Simulation(cfg, sink, truth_file=None, quiet=True, start="2026-12-08T10:00:00").run(6, speed=0)
    sample = {}
    for schema, value in sink.records:
        sample.setdefault(schema, value)
    registry = SchemaRegistryClient.new_client({"url": "mock://nightswatch-evolution"})
    ctx = SerializationContext("nw.raw.network", MessageField.VALUE)
    for name in SCHEMA_VERSIONS["network"]:
        payload = AvroSerializer(registry, load_schema_str(name))(sample[name], ctx)
        assert AvroDeserializer(registry)(payload, ctx) == sample[name]  # reader uses the WRITER's id


def test_v1_bytes_cannot_be_read_with_the_v2_schema_alone():
    """Why consumers must decode with the writer's schema: Avro bytes aren't self-describing."""
    import io

    from fastavro import parse_schema, schemaless_reader, schemaless_writer

    v1 = parse_schema(json.loads(load_schema_str("network_flow")))
    v2 = parse_schema(json.loads(load_schema_str("network_flow_v2")))
    record = {
        "event_id": "e",
        "ts": "1",
        "sensor": "fw",
        "src_ip": "10.0.0.1",
        "src_port": 1,
        "dst_ip": "1.1.1.1",
        "dst_port": 443,
        "protocol": "TCP",
        "bytes_out": 1,
        "bytes_in": 1,
        "duration_ms": 1,
        "src_hostname": None,
    }
    buf = io.BytesIO()
    schemaless_writer(buf, v1, record)
    with pytest.raises(EOFError):  # naive: pretend the v1 bytes were written with v2
        schemaless_reader(io.BytesIO(buf.getvalue()), v2)
    resolved = schemaless_reader(io.BytesIO(buf.getvalue()), v1, v2)  # writer v1, reader v2
    assert resolved["app_protocol"] is None and resolved["dst_port"] == 443


def test_progress_counts_each_event_once(cfg):
    """Regression: per-contract-version counters made the live 'sent' total double-count."""
    sim, sink, summary = run(cfg, 15, start="2026-12-08T10:00:00")
    assert sim._sent() == len(sink.sent) + len(sink.dlq)
