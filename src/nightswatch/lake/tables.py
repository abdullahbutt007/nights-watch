"""Lakehouse table definitions: one place for names, schemas, partitioning and table properties.

bronze.raw_events    every raw Kafka message exactly as received (bytes + Kafka coordinates)
silver.events        the clean, enriched, deduplicated event stream (Stage 2's contract)
silver.quarantine    events that failed the data-quality gate, with the reason
"""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import types as T

from ..stream.normalize import BASE_FIELDS, EVOLVED_FIELDS

BRONZE = "lake.bronze.raw_events"
SILVER = "lake.silver.events"
QUARANTINE = "lake.silver.quarantine"
ALL_TABLES = (BRONZE, SILVER, QUARANTINE)

BRONZE_SCHEMA = T.StructType(
    [
        T.StructField("topic", T.StringType()),
        T.StructField("kafka_partition", T.IntegerType()),
        T.StructField("kafka_offset", T.LongType()),
        T.StructField("kafka_key", T.StringType()),
        T.StructField("value", T.BinaryType()),  # untouched bytes: Confluent-framed Avro or JSON (DLQ)
        T.StructField("schema_id", T.IntegerType()),  # Schema Registry id from the Avro header, null for JSON
        T.StructField("ingest_time", T.TimestampType()),  # Kafka timestamp
        T.StructField("landed_at", T.TimestampType()),  # when it reached the lakehouse
    ]
)


def _fields(pairs):
    return [T.StructField(n, t) for n, t in pairs]


# Evolved fields go last, after the pipeline columns, matching where ALTER TABLE ADD COLUMN puts them.
SILVER_SCHEMA = T.StructType(
    _fields(BASE_FIELDS) + [T.StructField("processed_at", T.TimestampType())] + _fields(EVOLVED_FIELDS)
)

QUARANTINE_SCHEMA = T.StructType(
    _fields(BASE_FIELDS)
    + [T.StructField("dq_error", T.StringType()), T.StructField("processed_at", T.TimestampType())]
    + _fields(EVOLVED_FIELDS)
)

# Iceberg table properties shared by every table.
PROPERTIES = {
    "format-version": "2",
    "write.parquet.compression-codec": "zstd",
    "write.target-file-size-bytes": str(128 * 1024 * 1024),
    "write.metadata.delete-after-commit.enabled": "true",  # keep metadata.json files from piling up
    "write.metadata.previous-versions-max": "50",
    "commit.retry.num-retries": "10",  # compaction and streaming commit concurrently
}

SPECS = {
    BRONZE: (BRONZE_SCHEMA, "topic, days(ingest_time)"),
    SILVER: (SILVER_SCHEMA, "days(event_time), event_type"),
    QUARANTINE: (QUARANTINE_SCHEMA, "days(processed_at)"),
}


def ddl(table: str) -> str:
    schema, partitioning = SPECS[table]
    cols = ",\n  ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in schema.fields)
    props = ", ".join(f"'{k}'='{v}'" for k, v in PROPERTIES.items())
    return (
        f"CREATE TABLE IF NOT EXISTS {table} (\n  {cols}\n)\nUSING iceberg\n"
        f"PARTITIONED BY ({partitioning})\nTBLPROPERTIES ({props})"
    )


def evolve_statements(table: str, existing_columns: list[str]) -> list[str]:
    """ALTER statements adding any contract field the live table doesn't have yet (in order, at the end).

    Iceberg tracks columns by id, not position or name, so adding one is a metadata-only change:
    no data file is rewritten, and rows written before it simply read the new column as null.
    """
    have = {c.lower() for c in existing_columns}
    schema, _ = SPECS[table]
    return [
        f"ALTER TABLE {table} ADD COLUMNS (`{f.name}` {f.dataType.simpleString()})"
        for f in schema.fields
        if f.name.lower() not in have
    ]


def ensure_tables(spark: SparkSession) -> None:
    """Create missing tables; evolve existing ones to the current contract."""
    for ns in sorted({t.rsplit(".", 1)[0] for t in ALL_TABLES}):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}")
    for table in ALL_TABLES:
        spark.sql(ddl(table))
        for stmt in evolve_statements(table, spark.table(table).columns):
            spark.sql(stmt)
            print(f"  schema evolution: {stmt}", flush=True)
