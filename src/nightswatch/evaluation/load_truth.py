"""Load the answer key into the lake: every attack the simulator ran, from its ground-truth topic.

python -m nightswatch.evaluation.load_truth      (make score runs it)

The detectors never read this table: only the evaluation models do, to mark their homework.
It's tiny (one row per attack), so each load simply replaces the table's contents.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

from ..analytics.trino_client import connect
from ..config import load_config

TABLE = "lake.evaluation.ground_truth"

DDL = [
    "CREATE SCHEMA IF NOT EXISTS lake.evaluation",
    f"""CREATE TABLE IF NOT EXISTS {TABLE} (
        attack_id    varchar,
        attack_type  varchar,
        start_time   timestamp(6) with time zone,
        end_time     timestamp(6) with time zone,
        actor        varchar,
        targets      array(varchar),
        event_count  integer,
        description  varchar
    )""",
]


def read_topic(max_empty_polls: int = 10) -> list[dict]:
    """Every record on the ground-truth topic, decoded through the Schema Registry (latest wins per attack)."""
    from confluent_kafka import Consumer
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroDeserializer
    from confluent_kafka.serialization import MessageField, SerializationContext

    k = load_config()["kafka"]
    topic = k["topics"]["ground_truth"]
    deserialize = AvroDeserializer(SchemaRegistryClient({"url": k["schema_registry_url"]}))
    consumer = Consumer(
        {
            "bootstrap.servers": k["bootstrap_servers"],
            "group.id": f"truth-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    attacks: dict[str, dict] = {}
    empty = 0
    try:
        while empty < max_empty_polls:
            msg = consumer.poll(0.5)
            if msg is None:
                empty += 1
                continue
            if msg.error():
                raise SystemExit(f"Kafka error: {msg.error()}")
            empty = 0
            rec = deserialize(msg.value(), SerializationContext(topic, MessageField.VALUE))
            attacks[rec["attack_id"]] = rec
    finally:
        consumer.close()
    return sorted(attacks.values(), key=lambda r: r["start_ts_ms"])


def _q(text: str) -> str:
    return "'" + str(text).replace("'", "''") + "'"


def _ts(ms: int) -> str:
    iso = datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")
    return f"TIMESTAMP '{iso} UTC'"


def insert_sql(records: list[dict]) -> str:
    rows = [
        "("
        + ", ".join(
            [
                _q(r["attack_id"]),
                _q(r["attack_type"]),
                _ts(r["start_ts_ms"]),
                _ts(r["end_ts_ms"]),
                _q(r["actor"]),
                "ARRAY[" + ", ".join(_q(t) for t in r["targets"]) + "]"
                if r["targets"]
                else "CAST(ARRAY[] AS array(varchar))",
                str(int(r["event_count"])),
                _q(r["description"]),
            ]
        )
        + ")"
        for r in records
    ]
    return f"INSERT INTO {TABLE} VALUES\n" + ",\n".join(rows)


def main() -> int:
    records = read_topic()
    if not records:
        raise SystemExit("No attacks on the ground-truth topic. Generate data first: make dataset")
    conn = connect()
    cur = conn.cursor()
    for stmt in DDL + [f"DELETE FROM {TABLE}", insert_sql(records)]:
        cur.execute(stmt)
        cur.fetchall()
    print(f"Loaded {len(records)} attacks into {TABLE}:")
    for r in records:
        print(f"  {r['attack_id']}  {r['attack_type']:<17} {r['description']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
