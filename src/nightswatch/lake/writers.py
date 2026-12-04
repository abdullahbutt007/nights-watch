"""Streaming writes into the lakehouse.

bronze      raw topics -> lake.bronze.raw_events     Iceberg streaming sink (exactly-once per checkpoint)
silver      nw.events.clean -> lake.silver.events     MERGE on event_id (idempotent: replays can't duplicate)
quarantine  nw.events.quarantine -> lake.silver.quarantine   Iceberg streaming sink

The lake is fed from Kafka, not from inside the Stage 2 query: the clean stream keeps its 5-second
latency for live consumers, while the lake commits once a minute (fewer, bigger files, far fewer
snapshots), and either side can be stopped, replayed or rebuilt without touching the other.
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from .tables import BRONZE, QUARANTINE, QUARANTINE_SCHEMA, SILVER, SILVER_SCHEMA

SILVER_BATCH_VIEW = "nw_silver_batch"


def schema_id(value: Column) -> Column:
    """Confluent wire format: magic byte 0, then a 4-byte big-endian schema id. Null if not Avro."""
    header_hex = F.hex(F.substring(value, 2, 4))
    return F.when(F.substring(value, 1, 1) == F.expr("X'00'"), F.conv(header_hex, 16, 10).cast("int"))


def kafka_stream(spark: SparkSession, cfg: dict, topics: list[str]) -> DataFrame:
    """Kafka source for a lake writer.

    The cap per micro-batch is the lake's own (not Stage 2's 60k): with one batch a minute, the cap
    IS the maximum throughput. 60k/min is below the live peak (~140k/min), so the lake would fall
    further behind every minute. Found by `make lake-verify` on the first run.
    """
    k = cfg["kafka"]
    cap = cfg["lake"].get("max_offsets_per_trigger", k["max_offsets_per_trigger"])
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", k["bootstrap_servers"])
        .option("subscribe", ",".join(topics))
        .option("startingOffsets", k["starting_offsets"])
        .option("maxOffsetsPerTrigger", cap)
        .option("failOnDataLoss", "false")
        .load()
    )


def to_bronze(raw: DataFrame) -> DataFrame:
    return raw.select(
        F.col("topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value"),
        schema_id(F.col("value")).alias("schema_id"),
        F.col("timestamp").alias("ingest_time"),
        F.current_timestamp().alias("landed_at"),
    )


def parse_json(raw: DataFrame, schema: T.StructType) -> DataFrame:
    """Kafka JSON value -> typed columns (the inverse of the Stage 2 `to_kafka`)."""
    parsed = F.from_json(F.col("value").cast("string"), schema, {"mode": "PERMISSIVE"})
    return raw.select(parsed.alias("r")).select("r.*")


def merge_sql(lo, hi) -> str:
    """Insert-only MERGE: rows whose event_id is already in silver are skipped.

    Matching on event_time as well (an event's time never changes) plus the batch's time range
    lets Iceberg prune to the few daily partitions involved instead of scanning the whole table.
    Spark rewrites an insert-only MERGE as an anti-join + append, so no data files are rewritten.
    """
    return f"""
        MERGE INTO {SILVER} t
        USING {SILVER_BATCH_VIEW} s
        ON  t.event_id = s.event_id
        AND t.event_time = s.event_time
        AND t.event_time BETWEEN TIMESTAMP '{lo}' AND TIMESTAMP '{hi}'
        WHEN NOT MATCHED THEN INSERT *
    """


def merge_into_silver(batch: DataFrame, batch_id: int) -> None:
    rows = batch.filter(F.col("event_id").isNotNull() & F.col("event_time").isNotNull()).dropDuplicates(["event_id"])
    bounds = rows.agg(F.min("event_time").alias("lo"), F.max("event_time").alias("hi")).first()
    if bounds.lo is None:
        return
    rows.createOrReplaceTempView(SILVER_BATCH_VIEW)
    rows.sparkSession.sql(merge_sql(bounds.lo, bounds.hi))


def start_lake_queries(spark: SparkSession, cfg: dict) -> list:
    k, lake = cfg["kafka"], cfg["lake"]
    ckpt = Path(cfg["paths"]["checkpoints"])
    every = lake.get("trigger", "60 seconds")

    bronze_topics = [*k["sources"].values(), *k.get("bronze_extra", [])]
    q_bronze = (
        to_bronze(kafka_stream(spark, cfg, bronze_topics))
        .writeStream.format("iceberg")
        .queryName("bronze")
        .outputMode("append")
        .option("checkpointLocation", str(ckpt / "lake_bronze"))
        .option("fanout-enabled", "true")  # many topic/day partitions per batch, no pre-sort needed
        .trigger(processingTime=every)
        .toTable(BRONZE)
    )
    q_silver = (
        parse_json(kafka_stream(spark, cfg, [k["sinks"]["clean"]]), SILVER_SCHEMA)
        .writeStream.queryName("silver")
        .foreachBatch(merge_into_silver)
        .option("checkpointLocation", str(ckpt / "lake_silver"))
        .trigger(processingTime=every)
        .start()
    )
    q_quarantine = (
        parse_json(kafka_stream(spark, cfg, [k["sinks"]["quarantine"]]), QUARANTINE_SCHEMA)
        .writeStream.format("iceberg")
        .queryName("lake_quarantine")
        .outputMode("append")
        .option("checkpointLocation", str(ckpt / "lake_quarantine"))
        .option("fanout-enabled", "true")
        .trigger(processingTime=every)
        .toTable(QUARANTINE)
    )
    return [q_bronze, q_silver, q_quarantine]
