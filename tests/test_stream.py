"""Stage 2 tests: the Spark normalisation, run in batch mode on real simulator output.

Needs PySpark + Java. On a Mac run them inside the Spark container:  make test-spark
"""

from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone

import pytest

# PySpark hands timestamps back in the Python process's local zone: pin it so results are UTC.
os.environ["TZ"] = "UTC"
time.tzset()

pyspark = pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from nightswatch.config import SCHEMA_FILES, load_config, load_schema_str  # noqa: E402
from nightswatch.simulator.engine import Simulation  # noqa: E402
from nightswatch.simulator.reference import asset_rows, user_rows  # noqa: E402
from nightswatch.simulator.sinks import NullSink  # noqa: E402
from nightswatch.stream.normalize import (  # noqa: E402
    UNIFIED_COLUMNS,
    avro_to_struct,
    norm_host,
    norm_user,
    normalise,
    parse_ts,
    ts_format,
)

TZ, YEAR = "Europe/London", 2026


class Capture(NullSink):
    def __init__(self, topics):
        super().__init__(topics)
        self.rows = {s: [] for s in ("auth", "network", "dns", "file")}
        self.truth = []

    def _write(self, topic, key, value, stream, schema=None):
        if stream == "ground_truth":
            self.truth.append(value)
        else:
            self.rows[stream].append(value)


@pytest.fixture(scope="module")
def spark():
    s = (
        SparkSession.builder.master("local[2]")
        .appName("nw-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    yield s
    s.stop()


@pytest.fixture(scope="module")
def simulated():
    cfg = load_config()
    cfg["attacks"]["per_sim_day"] = 0
    cfg["attacks"]["scripted"] = [
        {"type": "brute_force", "at": "2026-12-08T10:05:00"},
        {"type": "lateral_movement", "at": "2026-12-08T10:10:00"},
    ]
    sink = Capture(cfg["kafka"]["topics"])
    sim = Simulation(cfg, sink, truth_file=None, quiet=True, start="2026-12-08T09:50:00")
    sim.run(40, speed=0)
    return sim, sink


def raw_frames(spark, sink):
    frames = {}
    for i, (stream, rows) in enumerate(sink.rows.items()):
        schema = avro_to_struct(json.loads(load_schema_str(SCHEMA_FILES[stream])))
        df = spark.createDataFrame([tuple(r.get(f.name) for f in schema.fields) for r in rows], schema)
        frames[stream] = (
            df.withColumn("kafka_topic", F.lit(f"nw.raw.{stream}"))
            .withColumn("kafka_partition", F.lit(i))
            .withColumn("kafka_offset", F.monotonically_increasing_id())
            .withColumn("ingest_time", F.current_timestamp())
        )
    return frames


@pytest.fixture(scope="module")
def clean(spark, simulated):
    sim, sink = simulated
    assets = spark.createDataFrame(asset_rows(sim.company))
    users = spark.createDataFrame(user_rows(sim.company))
    return normalise(raw_frames(spark, sink), assets, users, TZ, YEAR).cache()


# ---------------------------------------------------------------- unit: parsing & identities
@pytest.mark.parametrize(
    "raw,fmt,expected",
    [
        ("2026-12-07T08:03:12.123+00:00", "iso8601_offset", datetime(2026, 12, 7, 8, 3, 12, 123000)),
        ("2026-07-07T08:03:12.000+01:00", "iso8601_offset", datetime(2026, 7, 7, 7, 3, 12)),  # BST -> UTC
        ("1796629392123", "epoch_ms", datetime(2026, 12, 7, 7, 43, 12, 123000)),
        ("Dec  7 08:03:12", "syslog", datetime(2026, 12, 7, 8, 3, 12)),
        ("Dec 17 08:03:12", "syslog", datetime(2026, 12, 17, 8, 3, 12)),
        ("Jul  7 08:03:12", "syslog", datetime(2026, 7, 7, 7, 3, 12)),  # local BST
        ("2026-12-07 08:03:12", "naive_local", datetime(2026, 12, 7, 8, 3, 12)),
        ("2026-07-07 08:03:12", "naive_local", datetime(2026, 7, 7, 7, 3, 12)),  # local BST
        ("yesterday-ish", "unknown", None),
    ],
)
def test_timestamp_formats(spark, raw, fmt, expected):
    row = (
        spark.createDataFrame([(raw,)], ["ts"])
        .select(ts_format(F.col("ts")).alias("f"), parse_ts(F.col("ts"), TZ, YEAR).alias("t"))
        .first()
    )
    assert row.f == fmt
    assert row.t == expected


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("MERIDIAN\\JTAYLOR", "jtaylor"),
        ("jtaylor@meridian.local", "jtaylor"),
        ("Jtaylor", "jtaylor"),
        ("meridian\\jtaylor", "jtaylor"),
        ("admin", "admin"),
    ],
)
def test_user_normalisation(spark, raw, expected):
    assert spark.createDataFrame([(raw,)], ["u"]).select(norm_user(F.col("u"))).first()[0] == expected


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("fin-l042.meridian.local", "FIN-L042"),
        ("fin-l042", "FIN-L042"),
        ("FIN-L042", "FIN-L042"),
        ("dc01", "DC01"),
    ],
)
def test_host_normalisation(spark, raw, expected):
    assert spark.createDataFrame([(raw,)], ["h"]).select(norm_host(F.col("h"))).first()[0] == expected


# ---------------------------------------------------------------- integration: real simulator data
def test_contract_columns(clean):
    assert clean.columns == [*UNIFIED_COLUMNS, "dq_error"]


def test_every_event_survives_and_parses(clean, simulated):
    _, sink = simulated
    assert clean.count() == sum(len(v) for v in sink.rows.values())
    assert clean.filter(F.col("dq_error").isNotNull()).count() == 0
    assert clean.filter(F.col("ts_format") == "unknown").count() == 0
    assert {r.ts_format for r in clean.select("ts_format").distinct().collect()} == {
        "iso8601_offset",
        "epoch_ms",
        "syslog",
        "naive_local",
    }


def test_all_sources_agree_on_time(clean):
    """Four formats, one clock: every event type must land inside the simulated window (UTC, December = GMT)."""
    lo, hi = datetime(2026, 12, 8, 9, 50), datetime(2026, 12, 8, 10, 31)
    for r in clean.groupBy("event_type").agg(F.min("event_time").alias("a"), F.max("event_time").alias("b")).collect():
        assert lo <= r.a and r.b <= hi, r


def test_identities_are_canonical(clean):
    users = [r.user for r in clean.select("user").where("user is not null").distinct().collect()]
    assert users and all(u == u.lower() and "\\" not in u and "@" not in u for u in users)
    hosts = [r.src_host for r in clean.select("src_host").where("src_host is not null").distinct().collect()]
    assert all(h == h.upper() and "." not in h for h in hosts)


def test_enrichment_resolves_laptops_from_ip(clean, simulated):
    """Network flows often have no hostname — the IP lookup must fill it in."""
    sim, _ = simulated
    by_host = {e.hostname: e for e in sim.company.employees}
    flows = clean.filter("event_type = 'network' AND src_ip LIKE '10.20.%'")
    assert flows.filter("src_host IS NULL").count() == 0
    for r in flows.select("src_host", "src_owner", "src_dept").distinct().limit(50).collect():
        assert by_host[r.src_host].username == r.src_owner
        assert by_host[r.src_host].dept == r.src_dept


def test_staff_and_strangers(clean):
    assert (
        clean.filter(
            "user_known = false AND user NOT IN ('admin','administrator','vpnuser','test','backup',"
            "'svc_backup','svc_deploy')"
        ).count()
        == 0
    )
    assert clean.filter("user_known = false").count() > 0  # the brute-forcer tried 'admin' etc.


def test_attacker_is_external_and_unowned(clean, simulated):
    _, sink = simulated
    attacker = next(t["actor"] for t in sink.truth if t["attack_type"] == "brute_force")
    rows = (
        clean.filter(F.col("src_ip") == attacker).select("src_internal", "src_owner", "src_host").distinct().collect()
    )
    assert rows == [T.Row(src_internal=False, src_owner=None, src_host=None)]


def test_dq_gate_catches_bad_rows(spark, simulated):
    sim, _ = simulated
    strict = avro_to_struct(json.loads(load_schema_str("dns_query")))
    schema = T.StructType([T.StructField(f.name, f.dataType, True) for f in strict.fields])  # undecodable -> nulls
    df = spark.createDataFrame(
        [
            ("id-1", "not a time", "dns01", "10.20.10.11", "x.com", "A", "NOERROR", None),
            (None, "Dec  7 08:03:12", "dns01", "10.20.10.11", "x.com", "A", "NOERROR", None),
        ],
        schema,
    )
    df = (
        df.withColumn("kafka_topic", F.lit("t"))
        .withColumn("kafka_partition", F.lit(0))
        .withColumn("kafka_offset", F.lit(0).cast("long"))
        .withColumn("ingest_time", F.lit(datetime(2026, 12, 7, tzinfo=timezone.utc)).cast("timestamp"))
    )
    out = normalise(
        {"dns": df},
        spark.createDataFrame(asset_rows(sim.company)),
        spark.createDataFrame(user_rows(sim.company)),
        TZ,
        YEAR,
    )
    assert sorted(r.dq_error for r in out.collect()) == [
        "missing_event_id_or_undecodable",
        "unparseable_timestamp:unknown",
    ]


# ---------------------------------------------------------------- streaming semantics
def run_stream(spark, sim, rows_by_stream, tmp_path, files, watermark, per_source=True):
    """Run the real streaming path with a file source standing in for Kafka.

    `files[stream]` = how many files (so how many micro-batches) that source is split into.
    Returns (output rows, rows dropped by the watermark, number of micro-batches).
    """
    from nightswatch.stream.job import deduplicate

    spark.conf.set(
        "spark.sql.streaming.stateStore.providerClass",
        "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
    )
    raw = {}
    for stream, rows in rows_by_stream.items():
        d = tmp_path / stream
        d.mkdir()
        n = files[stream]
        size = -(-len(rows) // n)
        for i in range(n):
            (d / f"part-{i:03d}.json").write_text("\n".join(json.dumps(r) for r in rows[i * size : (i + 1) * size]))
        schema = avro_to_struct(json.loads(load_schema_str(SCHEMA_FILES[stream])))
        raw[stream] = (
            spark.readStream.schema(schema)
            .option("maxFilesPerTrigger", 1)
            .json(str(d))
            .withColumn("kafka_topic", F.lit(f"nw.raw.{stream}"))
            .withColumn("kafka_partition", F.lit(0))
            .withColumn("kafka_offset", F.lit(0).cast("long"))
            .withColumn("ingest_time", F.current_timestamp())
        )
    assets = spark.createDataFrame(asset_rows(sim.company))
    users = spark.createDataFrame(user_rows(sim.company))
    if per_source:
        parsed = normalise(raw, assets, users, TZ, YEAR, watermark=watermark)
    else:  # the original (buggy) design: one watermark after the union
        parsed = normalise(raw, assets, users, TZ, YEAR).withWatermark("event_time", watermark)
    name = f"out_{tmp_path.name}".replace("-", "_")
    q = (
        deduplicate(parsed)
        .writeStream.format("memory")
        .queryName(name)
        .option("checkpointLocation", str(tmp_path / "ckpt"))
        .trigger(availableNow=True)
        .start()
    )
    q.awaitTermination(300)
    dropped = sum(op.get("numRowsDroppedByWatermark", 0) for p in q.recentProgress for op in p["stateOperators"])
    return spark.table(name), dropped, len(q.recentProgress)


def test_streaming_dedup_and_late_events(spark, simulated, tmp_path):
    """Unions, stream-static joins, watermark and RocksDB-backed dedup across micro-batches.
    Duplicates must vanish; late events must survive."""
    sim, sink = simulated
    out, dropped, batches = run_stream(spark, sim, sink.rows, tmp_path, dict.fromkeys(sink.rows, 2), "20 minutes")
    sent = [r["event_id"] for rows in sink.rows.values() for r in rows]
    assert len(sent) > len(set(sent)), "fixture should contain duplicate deliveries"
    assert out.count() == len(set(sent)), "exactly one row per distinct event_id"
    assert out.select("event_id").distinct().count() == out.count()
    assert batches >= 2, "should have taken more than one micro-batch"
    assert dropped == 0, "late events must not be lost"


@pytest.fixture(scope="module")
def clean_run():
    """40 simulated minutes with no chaos, so any watermark drop is a pipeline bug, not real lateness."""
    cfg = load_config()
    cfg["attacks"]["per_sim_day"] = 0
    cfg["chaos"].update(late_fraction=0, duplicate_fraction=0, malformed_fraction=0)
    sink = Capture(cfg["kafka"]["topics"])
    sim = Simulation(cfg, sink, truth_file=None, quiet=True, start="2026-12-08T09:50:00")
    sim.run(40, speed=0)
    return sim, sink


# Backlog replay: the small topics are read to the end in the first micro-batch, the big one in 8.
UNEVEN = {"auth": 1, "file": 1, "dns": 1, "network": 8}


def test_backlog_replay_regression_single_watermark_loses_data(spark, clean_run, tmp_path):
    """Documents the bug found in the first live backlog replay: one watermark after the union is
    dragged forward by the fastest source, and the slow source's events are dropped as 'late'."""
    sim, sink = clean_run
    out, dropped, _ = run_stream(spark, sim, sink.rows, tmp_path, UNEVEN, "5 minutes", per_source=False)
    assert dropped > 0
    assert out.count() < sum(len(r) for r in sink.rows.values())


def test_backlog_replay_per_source_watermarks_lose_nothing(spark, clean_run, tmp_path):
    """The fix: a watermark per source, combined with the 'min' policy -> nothing dropped."""
    sim, sink = clean_run
    out, dropped, batches = run_stream(spark, sim, sink.rows, tmp_path, UNEVEN, "5 minutes")
    assert batches >= 8
    assert dropped == 0
    assert out.count() == sum(len(r) for r in sink.rows.values())


# ---------------------------------------------------------------- Stage 3: schema evolution
def test_decoder_routes_each_message_to_its_writer_schema(spark):
    """Messages carry their writer's schema id; each is decoded only with that version, then
    projected onto the latest field list. Unknown ids and non-Avro bytes decode to nulls."""
    from nightswatch.stream.decode import decode_all_versions

    v1, v2 = load_schema_str("network_flow"), load_schema_str("network_flow_v2")
    base = {
        "ts": "1796629392123",
        "sensor": "fw-core01",
        "src_ip": "10.20.10.11",
        "src_port": 50000,
        "dst_ip": "10.10.0.20",
        "dst_port": 445,
        "protocol": "TCP",
        "bytes_out": 10,
        "bytes_in": 20,
        "duration_ms": 5,
        "src_hostname": None,
    }

    def framed(schema_id, record):
        return bytearray(b"\x00" + schema_id.to_bytes(4, "big") + json.dumps(record).encode())

    rows = [
        (framed(1, {**base, "event_id": "old"}),),
        (framed(2, {**base, "event_id": "new", "app_protocol": "smb"}),),
        (framed(99, {**base, "event_id": "from-the-future", "app_protocol": "x"}),),
        (bytearray(b'{"not": "avro"}'),),
    ]
    df = spark.createDataFrame(rows, "value binary")

    def fake_decode(body, writer_json):  # stands in for from_avro (needs the spark-avro jar)
        return F.from_json(body.cast("string"), avro_to_struct(json.loads(writer_json)))

    out = decode_all_versions(df, "value", [(1, v1), (2, v2)], v2, fake_decode).collect()
    assert [r._schema_id for r in out] == [1, 2, 99, None]
    assert (out[0].event_id, out[0].app_protocol, out[0].dst_port) == ("old", None, 445)
    assert (out[1].event_id, out[1].app_protocol, out[1].dst_port) == ("new", "smb", 445)
    assert out[2].event_id is None and out[2].app_protocol is None  # unknown id -> nulls -> quarantine
    assert out[3].event_id is None  # not Avro at all


def test_decoder_falls_back_to_local_contract_when_registry_is_empty(spark):
    from nightswatch.stream.decode import decode_all_versions

    v2 = load_schema_str("network_flow_v2")
    df = spark.createDataFrame(
        [(bytearray(b"\x00\x00\x00\x00\x07" + b'{"event_id": "x", "dst_port": 22}'),)], "value binary"
    )
    out = decode_all_versions(
        df, "value", [(None, v2)], v2, lambda b, w: F.from_json(b.cast("string"), avro_to_struct(json.loads(w)))
    ).first()
    assert (out.event_id, out.dst_port) == ("x", 22)


def test_app_protocol_flows_into_the_clean_contract(spark):
    cfg = load_config()
    cfg["attacks"]["per_sim_day"] = 0
    cfg["chaos"].update(late_fraction=0, duplicate_fraction=0, malformed_fraction=0)
    cfg["contracts"] = {"network_flow_v2_from": "2026-12-08T10:05:00"}
    sink = Capture(cfg["kafka"]["topics"])
    sim = Simulation(cfg, sink, truth_file=None, quiet=True, start="2026-12-08T10:00:00")
    sim.run(10, speed=0)
    clean = normalise(
        raw_frames(spark, sink),
        spark.createDataFrame(asset_rows(sim.company)),
        spark.createDataFrame(user_rows(sim.company)),
        TZ,
        YEAR,
    )
    upgrade = datetime(2026, 12, 8, 10, 5)
    net = clean.filter("event_type = 'network'")
    assert net.filter(F.col("event_time") < upgrade).filter("app_protocol IS NOT NULL").count() == 0
    after = net.filter(F.col("event_time") >= upgrade)
    assert after.count() > 0 and after.filter("app_protocol IS NULL").count() == 0
    assert clean.filter("event_type <> 'network' AND app_protocol IS NOT NULL").count() == 0
    assert clean.filter("dq_error IS NOT NULL").count() == 0
