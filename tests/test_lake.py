"""Stage 3 tests for the parts of the lakehouse code that don't need a live catalog.

The live parts (Iceberg writes, MERGE, time travel) are proven on the real stack by
`make lake-smoke` and `make lake-verify`.
"""

from __future__ import annotations

import os
import time
from datetime import datetime

import pytest

pyspark = pytest.importorskip("pyspark")
os.environ["TZ"] = "UTC"
time.tzset()

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from nightswatch.lake.tables import (  # noqa: E402
    ALL_TABLES,
    BRONZE,
    QUARANTINE,
    QUARANTINE_SCHEMA,
    SILVER,
    SILVER_SCHEMA,
    SPECS,
    ddl,
    evolve_statements,
)
from nightswatch.lake.writers import merge_sql, parse_json, to_bronze  # noqa: E402
from nightswatch.stream.decode import schema_id  # noqa: E402
from nightswatch.stream.job import to_kafka  # noqa: E402
from nightswatch.stream.normalize import BASE_FIELDS, EVOLVED_FIELDS, UNIFIED_COLUMNS  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    s = (
        SparkSession.builder.master("local[1]")
        .appName("nw-lake-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield s
    s.stop()


def test_schema_id_from_confluent_header(spark):
    avro = bytes([0, 0, 0, 1, 7]) + b"avro-body"  # magic 0, schema id 263 (0x00000107)
    json_ = b'{"original_topic": "nw.raw.dns"}'
    df = spark.createDataFrame([(bytearray(avro),), (bytearray(json_),)], "value binary")
    assert [r.id for r in df.select(schema_id(F.col("value")).alias("id")).collect()] == [263, None]


def test_bronze_keeps_bytes_untouched(spark):
    raw = spark.createDataFrame(
        [("nw.raw.dns", 3, 42, bytearray(b"k"), bytearray(bytes([0, 0, 0, 0, 5]) + b"x"), datetime(2026, 12, 7))],
        "topic string, partition int, offset long, key binary, value binary, timestamp timestamp",
    )
    r = to_bronze(raw).first()
    assert (r.topic, r.kafka_partition, r.kafka_offset, r.kafka_key, r.schema_id) == ("nw.raw.dns", 3, 42, "k", 5)
    assert bytes(r.value) == bytes([0, 0, 0, 0, 5]) + b"x"


def test_clean_json_round_trips_into_silver_schema(spark):
    """What Stage 2 writes to Kafka must parse back into exactly the silver schema, nulls and all."""
    row = dict.fromkeys(UNIFIED_COLUMNS)
    row.update(
        event_id="e-1",
        event_type="network",
        event_time=datetime(2026, 12, 7, 1, 20, 33, 123000),
        src_host="ENG-L057",
        src_internal=True,
        dst_port=443,
        bytes_out=123_456_789_012,
        kafka_partition=2,
        kafka_offset=99,
        ingest_time=datetime(2026, 12, 4, 14, 0),
        processed_at=datetime(2026, 12, 4, 14, 0, 5),
    )
    df = spark.createDataFrame([row], SILVER_SCHEMA)
    as_kafka = to_kafka(df, F.col("event_id"))
    back = parse_json(as_kafka, SILVER_SCHEMA)
    assert back.schema == SILVER_SCHEMA
    assert back.first().asDict() == df.first().asDict()


def test_table_schemas_match_the_job_with_evolved_fields_last():
    base = [n for n, _ in BASE_FIELDS]
    evolved = [n for n, _ in EVOLVED_FIELDS]
    assert evolved == ["app_protocol"]
    assert [f.name for f in SILVER_SCHEMA.fields] == [*base, "processed_at", *evolved]
    assert [f.name for f in QUARANTINE_SCHEMA.fields] == [*base, "dq_error", "processed_at", *evolved]
    # every column the job emits has a home in the table (JSON is matched by name)
    assert set(UNIFIED_COLUMNS) | {"processed_at"} == {f.name for f in SILVER_SCHEMA.fields}


def test_existing_tables_evolve_by_adding_columns_at_the_end():
    v1_silver = [f.name for f in SILVER_SCHEMA.fields if f.name != "app_protocol"]
    assert evolve_statements(SILVER, v1_silver) == [
        "ALTER TABLE lake.silver.events ADD COLUMNS (`app_protocol` string)"
    ]
    assert evolve_statements(SILVER, [f.name for f in SILVER_SCHEMA.fields]) == []  # already current
    assert evolve_statements(BRONZE, [f.name for f in SPECS[BRONZE][0].fields]) == []  # bytes: never changes


def test_table_ddl(spark):
    silver = ddl(SILVER)
    assert "CREATE TABLE IF NOT EXISTS lake.silver.events" in silver
    assert "PARTITIONED BY (days(event_time), event_type)" in silver
    assert "`user` string" in silver  # reserved-ish word, must be quoted
    assert "'format-version'='2'" in silver
    assert "PARTITIONED BY (days(processed_at))" in ddl(QUARANTINE)
    for t in ALL_TABLES:  # the column list must parse back into exactly the intended schema
        cols = ddl(t).split("(\n", 1)[1].rsplit("\n)\nUSING", 1)[0]
        parsed = spark.createDataFrame([], cols.replace("\n", " ")).schema
        assert [(f.name, f.dataType) for f in parsed.fields] == [(f.name, f.dataType) for f in SPECS[t][0].fields]


def test_merge_is_insert_only_and_partition_pruned():
    q = merge_sql(datetime(2026, 12, 7, 0, 0, 1), datetime(2026, 12, 7, 19, 59, 59))
    assert "WHEN NOT MATCHED THEN INSERT *" in q
    assert "WHEN MATCHED" not in q  # never updates or deletes existing rows
    assert "t.event_id = s.event_id" in q and "t.event_time = s.event_time" in q
    assert "BETWEEN TIMESTAMP '2026-12-07 00:00:01' AND TIMESTAMP '2026-12-07 19:59:59'" in q
