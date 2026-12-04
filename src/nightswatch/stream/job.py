"""Stage 2 streaming job: raw Kafka topics -> normalised, enriched, deduplicated events.

    python -m nightswatch.stream.job            (inside the Spark container: `make stream`)

Two streaming queries share the same parsing:
  * clean       valid events -> watermark -> dedup on event_id -> nw.events.clean
  * quarantine  events failing the data-quality gate             -> nw.events.quarantine
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import time
from pathlib import Path

import yaml
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.avro.functions import from_avro

from ..config import PROJECT_ROOT, SCHEMA_FILES
from .normalize import normalise

SPARK_PACKAGES = ",".join(
    [
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8",
        "org.apache.spark:spark-avro_2.12:3.5.8",
    ]
)


def load_pipeline_config(path: str | None = None) -> dict:
    with open(path or PROJECT_ROOT / "config" / "pipeline.yaml", encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def build_spark(cfg: dict) -> SparkSession:
    p = cfg["processing"]
    return (
        SparkSession.builder.appName("nightswatch-stage2")
        .master(os.environ.get("SPARK_MASTER", "local[4]"))
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.jars.packages", SPARK_PACKAGES)
        .config("spark.jars.ivy", os.environ.get("SPARK_IVY_DIR", "/opt/ivy"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(p["shuffle_partitions"]))
        # RocksDB keeps the dedup state off the JVM heap — the production choice for big state.
        .config(
            "spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
        )
        .config("spark.sql.streaming.metricsEnabled", "true")
        # Several sources, several watermarks: advance at the pace of the slowest (Spark's default,
        # set explicitly because correctness depends on it).
        .config("spark.sql.streaming.multipleWatermarkPolicy", "min")
        .config("spark.ui.port", "4040")
        .getOrCreate()
    )


def read_raw(spark: SparkSession, cfg: dict, event_type: str, topic: str) -> DataFrame:
    """Kafka -> decoded Avro fields as columns (+ Kafka metadata).

    Confluent wire format: byte 0 = magic (0), bytes 1-4 = schema id, then the Avro body.
    Spark's from_avro wants only the body, so we strip the 5-byte header. PERMISSIVE mode turns
    an undecodable record into nulls (-> quarantine) instead of killing the stream.
    """
    k = cfg["kafka"]
    schema_json = (Path(cfg["paths"]["schemas"]) / f"{SCHEMA_FILES[event_type]}.avsc").read_text()
    stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", k["bootstrap_servers"])
        .option("subscribe", topic)
        .option("startingOffsets", k["starting_offsets"])
        .option("maxOffsetsPerTrigger", k["max_offsets_per_trigger"])
        .option("failOnDataLoss", "false")
        .load()
    )
    body = F.expr("substring(value, 6, length(value) - 5)")
    decoded = from_avro(F.when(F.expr("substring(value, 1, 1) = X'00'"), body), schema_json, {"mode": "PERMISSIVE"})
    field_names = [f["name"] for f in json.loads(schema_json)["fields"]]
    return stream.select(
        *[decoded.getField(n).alias(n) for n in field_names],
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

    def parsed(watermark: str | None = None) -> DataFrame:
        raw = {t: read_raw(spark, cfg, t, topic) for t, topic in k["sources"].items()}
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
    quarantine = parsed().filter(F.col("dq_error").isNotNull()).withColumn("processed_at", F.current_timestamp())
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
    spark.sparkContext.setLogLevel("WARN")
    queries = start(cfg, spark)
    print(
        f"Streaming: {', '.join(cfg['kafka']['sources'].values())} -> "
        f"{cfg['kafka']['sinks']['clean']} (+ {cfg['kafka']['sinks']['quarantine']}). "
        f"Spark UI: http://localhost:4040",
        flush=True,
    )
    report(queries, args.report_every)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
