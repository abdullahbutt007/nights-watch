"""Stage 2 streaming job: raw Kafka topics -> normalised, enriched, deduplicated events.

    python -m nightswatch.stream.job            (inside the Spark container: `make stream`)

Two streaming queries share the same parsing:
  * clean       valid events -> watermark -> dedup on event_id -> nw.events.clean
  * quarantine  events failing the data-quality gate             -> nw.events.quarantine
"""

from __future__ import annotations

import argparse
import json
import signal
import time
from pathlib import Path

import yaml
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.avro.functions import from_avro

from ..config import PROJECT_ROOT, SCHEMA_FILES
from ..lake.catalog import lake_session
from ..lake.tables import ensure_tables
from ..lake.writers import start_lake_queries
from .decode import decode_all_versions, registry_versions
from .normalize import normalise


def load_pipeline_config(path: str | None = None) -> dict:
    with open(path or PROJECT_ROOT / "config" / "pipeline.yaml", encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def build_spark(cfg: dict) -> SparkSession:
    p = cfg["processing"]
    return lake_session(
        cfg,
        "nightswatch-stream",
        log_level="WARN",
        extra={
            "spark.sql.shuffle.partitions": str(p["shuffle_partitions"]),
            # RocksDB keeps the dedup state off the JVM heap — the production choice for big state.
            "spark.sql.streaming.stateStore.providerClass": (
                "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
            ),
            "spark.sql.streaming.metricsEnabled": "true",
            # Several sources, several watermarks: advance at the pace of the slowest (Spark's
            # default, set explicitly because correctness depends on it).
            "spark.sql.streaming.multipleWatermarkPolicy": "min",
            "spark.ui.port": "4040",
        },
    )


_VERSIONS_CACHE: dict[str, list[tuple[int | None, str]]] = {}


def known_versions(cfg: dict, event_type: str, topic: str) -> list[tuple[int | None, str]]:
    """Every registered writer schema for this topic, as [(schema id, schema json)], fetched once.

    Falls back to the local contract file (decode every message with it) if the registry has no
    versions yet, e.g. the very first run before anything was produced or registered.
    """
    if topic not in _VERSIONS_CACHE:
        subject = f"{topic}-value"
        found = registry_versions(cfg["kafka"]["schema_registry_url"], subject)
        if found:
            _VERSIONS_CACHE[topic] = [(sid, schema) for _, sid, schema in found]
            listed = ", ".join(f"v{v} (id {sid})" for v, sid, _ in found)
            print(f"  {subject:<26} decoding writer versions: {listed}", flush=True)
        else:
            local = (Path(cfg["paths"]["schemas"]) / f"{SCHEMA_FILES[event_type]}.avsc").read_text()
            _VERSIONS_CACHE[topic] = [(None, local)]
            print(f"  {subject:<26} not in the registry yet: decoding with the local contract", flush=True)
    return _VERSIONS_CACHE[topic]


def read_raw(spark: SparkSession, cfg: dict, event_type: str, topic: str, max_offsets: int | None = None) -> DataFrame:
    """Kafka -> decoded Avro fields as columns (+ Kafka metadata).

    Each message is decoded with the schema version that wrote it (see decode.py). PERMISSIVE mode
    turns an undecodable record into nulls (-> quarantine) instead of killing the stream.
    """
    k = cfg["kafka"]
    latest = (Path(cfg["paths"]["schemas"]) / f"{SCHEMA_FILES[event_type]}.avsc").read_text()
    stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", k["bootstrap_servers"])
        .option("subscribe", topic)
        .option("startingOffsets", k["starting_offsets"])
        .option("maxOffsetsPerTrigger", max_offsets or k["max_offsets_per_trigger"])
        .option("failOnDataLoss", "false")
        .load()
    )
    decoded = decode_all_versions(
        stream,
        "value",
        known_versions(cfg, event_type, topic),
        latest,
        lambda body, writer: from_avro(body, writer, {"mode": "PERMISSIVE"}),
    )
    field_names = [f["name"] for f in json.loads(latest)["fields"]]
    return decoded.select(
        *field_names,
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("ingest_time"),
    )


def load_reference(spark: SparkSession, cfg: dict) -> tuple[DataFrame, DataFrame]:
    ref = Path(cfg["paths"]["reference"])
    missing = [n for n in ("assets.csv", "users.csv") if not (ref / n).exists()]
    if missing:
        raise SystemExit(f"Reference data missing in {ref}: {missing}. Run `make reference` first.")
    assets = spark.read.option("header", True).csv(str(ref / "assets.csv")).cache()
    users = spark.read.option("header", True).csv(str(ref / "users.csv")).cache()
    print(f"Loaded reference data: {assets.count()} assets, {users.count()} users")
    return assets, users


def deduplicate(parsed: DataFrame) -> DataFrame:
    """Valid events only, exactly one copy per event_id.

    Expects per-source watermarks already applied (see `normalise`). Spark remembers each
    event_id until the watermark passes it, then forgets it, so state stays bounded.
    """
    return parsed.filter(F.col("dq_error").isNull()).drop("dq_error").dropDuplicatesWithinWatermark(["event_id"])


def to_kafka(df: DataFrame, key) -> DataFrame:
    """Kafka sink shape: string key + the whole row as a JSON value."""
    return df.select(
        key.cast("string").alias("key"), F.to_json(F.struct(*[F.col(c) for c in df.columns])).alias("value")
    )


def start(cfg: dict, spark: SparkSession):
    k, p, paths = cfg["kafka"], cfg["processing"], cfg["paths"]
    assets, users = load_reference(spark, cfg)

    def parsed(watermark: str | None = None, max_offsets: int | None = None) -> DataFrame:
        raw = {t: read_raw(spark, cfg, t, topic, max_offsets) for t, topic in k["sources"].items()}
        return normalise(raw, assets, users, p["local_timezone"], int(p["syslog_year"]), watermark)

    ckpt = Path(paths["checkpoints"])
    clean = deduplicate(parsed(p["watermark"])).withColumn("processed_at", F.current_timestamp())
    q_clean = (
        # Keyed by device, like the raw topics, so per-device order is preserved downstream.
        to_kafka(clean, F.coalesce("src_host", "src_ip", "event_id"))
        .writeStream.format("kafka")
        .queryName("clean")
        .option("kafka.bootstrap.servers", k["bootstrap_servers"])
        .option("topic", k["sinks"]["clean"])
        .option("checkpointLocation", str(ckpt / "clean"))
        .trigger(processingTime=p["trigger"])
        .start()
    )
    # The quarantine query triggers 12x less often than the clean one, so it gets a 12x bigger cap:
    # with the same cap it had 1/12th the throughput and took 33 min to catch up on a 9-day replay.
    quarantine = (
        parsed(max_offsets=p.get("quarantine_max_offsets_per_trigger"))
        .filter(F.col("dq_error").isNotNull())
        .withColumn("processed_at", F.current_timestamp())
    )
    q_quarantine = (
        to_kafka(quarantine, F.coalesce("kafka_topic", F.lit("unknown")))
        .writeStream.format("kafka")
        .queryName("quarantine")
        .option("kafka.bootstrap.servers", k["bootstrap_servers"])
        .option("topic", k["sinks"]["quarantine"])
        .option("checkpointLocation", str(ckpt / "quarantine"))
        .trigger(processingTime=p.get("quarantine_trigger", p["trigger"]))
        .start()
    )
    return [q_clean, q_quarantine]


def report(queries, every_s: float = 15.0) -> None:
    """Every `every_s` seconds, one line per query summarising all micro-batches since the last line.

    read/written/dropped are sums over those batches (plus running totals); `took` is the slowest
    batch, which is what matters for keeping up; watermark and dedup state are the latest values.
    """
    stop = {"flag": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))
    seen = {q.name: -1 for q in queries}
    totals = {q.name: {"read": 0, "written": 0, "dropped": 0} for q in queries}
    try:
        while not stop["flag"] and all(q.isActive for q in queries):
            time.sleep(every_s)
            for q in queries:
                new = [p for p in q.recentProgress if p["batchId"] > seen[q.name]]
                if not new:
                    continue
                seen[q.name] = new[-1]["batchId"]
                read = sum(p["numInputRows"] for p in new)
                written = sum(max(p.get("sink", {}).get("numOutputRows", 0) or 0, 0) for p in new)
                dropped = sum(op.get("numRowsDroppedByWatermark", 0) for p in new for op in p.get("stateOperators", []))
                slowest = max(p["durationMs"].get("triggerExecution", 0) for p in new)
                t = totals[q.name]
                t["read"], t["written"], t["dropped"] = t["read"] + read, t["written"] + written, t["dropped"] + dropped
                last = new[-1]
                line = (
                    f"[{q.name:<10}] batches {new[0]['batchId']:>4}-{last['batchId']:<4} | read {read:>7,} "
                    f"| written {written:>7,} | slowest {slowest:>6,} ms "
                    f"| totals read {t['read']:>9,} written {t['written']:>9,}"
                )
                wm = last.get("eventTime", {}).get("watermark")
                if wm:
                    line += f" | watermark {wm[:19]}"
                for op in last.get("stateOperators", []):
                    line += f" | dedup state {op['numRowsTotal']:,} | dropped late {t['dropped']:,}"
                print(line, flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        print("Stopping queries (offsets are checkpointed — restart resumes exactly here)...", flush=True)
        for q in queries:
            q.stop()
        for q in queries:
            if q.exception():
                print(f"[{q.name}] failed: {q.exception()}")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="nightswatch.stream.job")
    ap.add_argument("--config", default=None)
    ap.add_argument("--report-every", type=float, default=15.0)
    args = ap.parse_args(argv)

    cfg = load_pipeline_config(args.config)
    spark = build_spark(cfg)
    ensure_tables(spark)
    queries = start(cfg, spark) + start_lake_queries(spark, cfg)
    print(
        f"Streaming: {', '.join(cfg['kafka']['sources'].values())} -> "
        f"{cfg['kafka']['sinks']['clean']} (+ {cfg['kafka']['sinks']['quarantine']}) "
        f"-> lakehouse (bronze, silver, quarantine every {cfg['lake'].get('trigger', '60 seconds')}). "
        f"Spark UI: http://localhost:4040",
        flush=True,
    )
    report(queries, args.report_every)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
