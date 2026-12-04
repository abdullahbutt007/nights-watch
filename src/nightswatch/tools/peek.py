"""Read a few records back off a topic, decoded through the Schema Registry.

python -m nightswatch.tools.peek nw.raw.auth -n 5
python -m nightswatch.tools.peek nw.dlq -n 3
"""

from __future__ import annotations

import argparse
import json
import uuid

from ..config import load_config


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="nightswatch.tools.peek")
    p.add_argument("topic")
    p.add_argument("-n", type=int, default=5, help="how many records")
    p.add_argument("--latest", action="store_true", help="only new records (default: from the beginning)")
    args = p.parse_args(argv)

    from confluent_kafka import Consumer
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroDeserializer
    from confluent_kafka.serialization import MessageField, SerializationContext

    k = load_config()["kafka"]
    is_json = args.topic == k["topics"]["dlq"] or args.topic.startswith("nw.events.")  # JSON, not Avro
    deserialize = None if is_json else AvroDeserializer(SchemaRegistryClient({"url": k["schema_registry_url"]}))
    consumer = Consumer(
        {
            "bootstrap.servers": k["bootstrap_servers"],
            "group.id": f"peek-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "latest" if args.latest else "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([args.topic])
    seen, empty_polls = 0, 0
    try:
        while seen < args.n and empty_polls < 20:
            msg = consumer.poll(0.5)
            if msg is None:
                empty_polls += 1
                continue
            if msg.error():
                print(f"error: {msg.error()}")
                continue
            empty_polls = 0
            if is_json:
                value = json.loads(msg.value())
            else:
                value = deserialize(msg.value(), SerializationContext(msg.topic(), MessageField.VALUE))
            key = msg.key().decode() if msg.key() else None
            print(f"[partition {msg.partition()} offset {msg.offset()}] key={key}")
            print(json.dumps(value, indent=2, default=str))
            seen += 1
    finally:
        consumer.close()
    if seen == 0:
        print("No records yet — is the simulator running?")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
