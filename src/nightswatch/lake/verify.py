"""Prove Stage 3: the lakehouse holds exactly what Kafka holds — nothing lost, nothing duplicated.

    python -m nightswatch.lake.verify        (`make lake-verify`)

Run it once the stream has caught up (the lake commits every 60 s).
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ..stream.job import load_pipeline_config
from .catalog import lake_session
from .tables import BRONZE, QUARANTINE, SILVER


def kafka_batch(spark: SparkSession, cfg: dict, topics: list[str]) -> DataFrame:
    return (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", cfg["kafka"]["bootstrap_servers"])
        .option("subscribe", ",".join(topics))
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )


def main() -> int:
    cfg = load_pipeline_config()
    k = cfg["kafka"]
    spark = lake_session(cfg, "nightswatch-lake-verify")
    results: list[tuple[str, bool, str]] = []

    def check(name: str, ok: bool, detail: str) -> None:
        results.append((name, ok, detail))

    print("Night's Watch — Stage 3 verification (Kafka vs lakehouse)\n")

    # ---------------- bronze: every raw message, exactly once
    topics = [*k["sources"].values(), *k.get("bronze_extra", [])]
    kafka_counts = {
        r.topic: r.n for r in kafka_batch(spark, cfg, topics).groupBy("topic").agg(F.count("*").alias("n")).collect()
    }
    bronze = spark.table(BRONZE)
    bronze_counts = {r.topic: r.n for r in bronze.groupBy("topic").agg(F.count("*").alias("n")).collect()}
    bronze_total = sum(bronze_counts.values())
    bronze_distinct = bronze.select("topic", "kafka_partition", "kafka_offset").distinct().count()
    print("  bronze.raw_events vs Kafka, per topic:")
    for t in topics:
        print(f"    {t:<18} kafka {kafka_counts.get(t, 0):>9,}   bronze {bronze_counts.get(t, 0):>9,}")
    check(
        "Bronze: every raw message landed",
        all(bronze_counts.get(t, 0) == kafka_counts.get(t, 0) for t in topics),
        f"{bronze_counts} vs {kafka_counts}",
    )
    check(
        "Bronze: no message landed twice",
        bronze_distinct == bronze_total,
        f"{bronze_total - bronze_distinct:,} duplicates",
    )
    avro = bronze.filter("topic LIKE 'nw.raw.%'")
    check(
        "Bronze: every raw Avro message carries its Schema Registry id",
        avro.filter("schema_id IS NULL").count() == 0,
        "missing ids",
    )

    # ---------------- silver: every distinct clean event, exactly once
    clean_ids = (
        kafka_batch(spark, cfg, [k["sinks"]["clean"]])
        .select(F.get_json_object(F.col("value").cast("string"), "$.event_id").alias("event_id"))
        .distinct()
    )
    silver = spark.table(SILVER)
    silver_total = silver.count()
    silver_ids = silver.select("event_id").distinct()
    silver_distinct = silver_ids.count()
    missing = clean_ids.join(silver_ids, "event_id", "left_anti").count()
    extra = silver_ids.join(clean_ids, "event_id", "left_anti").count()
    print(f"\n  silver.events: {silver_total:,} rows, {clean_ids.count():,} distinct events in {k['sinks']['clean']}")
    check("Silver: every clean event present", missing == 0, f"{missing:,} missing")
    check(
        "Silver: no duplicates (idempotent MERGE)",
        silver_distinct == silver_total,
        f"{silver_total - silver_distinct:,} duplicates",
    )
    check("Silver: nothing that isn't in the clean stream", extra == 0, f"{extra:,} unknown")

    # ---------------- quarantine
    q_kafka = kafka_batch(spark, cfg, [k["sinks"]["quarantine"]]).count()
    q_lake = spark.table(QUARANTINE).count()
    print(f"  silver.quarantine: {q_lake:,} rows ({q_kafka:,} in {k['sinks']['quarantine']})")
    check("Quarantine: matches its topic", q_lake == q_kafka, f"{q_lake} vs {q_kafka}")

    print("\n" + "=" * 66)
    for name, ok, detail in results:
        print(f"  {'PASS' if ok else 'FAIL'}  {name}" + ("" if ok else f"  ({detail})"))
    print("=" * 66)
    if not all(ok for _, ok, _ in results):
        print("  If counts are just short, the lake may still be catching up (it commits every 60 s).")
    spark.stop()
    return 0 if all(ok for _, ok, _ in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
