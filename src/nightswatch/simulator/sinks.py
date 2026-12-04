"""Where events go: Kafka (Avro + Schema Registry), local JSONL files, or nowhere (benchmarking).

Every sink enforces the same data contract: a record that doesn't match its Avro schema
is never written to its topic. It goes to the dead-letter queue with the reason attached.
"""

from __future__ import annotations

import json
import time
from collections import Counter
from pathlib import Path

from fastavro import parse_schema
from fastavro.validation import ValidationError, validate

from ..config import SCHEMA_FILES, SCHEMA_VERSIONS, load_schema_str
from .events import Event

ALL_SCHEMAS = [name for versions in SCHEMA_VERSIONS.values() for name in versions]


class ContractValidator:
    """Validates a record against the exact contract version it claims to be written with."""

    def __init__(self):
        self.schemas = {name: parse_schema(json.loads(load_schema_str(name))) for name in ALL_SCHEMAS}

    def check(self, schema: str, record: dict) -> str | None:
        """Returns None if valid, otherwise a short error message."""
        try:
            validate(record, self.schemas[schema], raise_errors=True)
            return None
        except ValidationError as exc:
            return str(exc).replace("\n", " ")[:300]
        except Exception as exc:  # e.g. missing field raises KeyError-ish inside fastavro
            return f"{type(exc).__name__}: {exc}"[:300]


def dlq_payload(ev: Event, topic: str, error: str) -> dict:
    return {
        "original_topic": topic,
        "key": ev.key,
        "error": error,
        "payload": ev.value,
        "rejected_at_ms": int(time.time() * 1000),
    }


class BaseSink:
    def __init__(self, topics: dict[str, str]):
        self.topics = topics
        self.validator = ContractValidator()
        self.counts: Counter = Counter()

    def send(self, ev: Event) -> None:
        topic = self.topics[ev.stream]
        schema = ev.schema or SCHEMA_FILES[ev.stream]
        error = self.validator.check(schema, ev.value)
        if error:
            self._write_dlq(ev, topic, error)
            self.counts["dlq"] += 1
        else:
            self._write(topic, ev.key, ev.value, ev.stream, schema=schema)
            self.counts[ev.stream] += 1
            self.counts[f"schema:{schema}"] += 1

    def send_ground_truth(self, record: dict) -> None:
        schema = SCHEMA_FILES["ground_truth"]
        self._write(self.topics["ground_truth"], record["attack_id"], record, "ground_truth", schema=schema)
        self.counts["ground_truth"] += 1

    def poll(self) -> None:
        pass

    def close(self) -> None:
        pass

    def _write(self, topic: str, key: str, value: dict, stream: str, schema: str) -> None:  # pragma: no cover
        raise NotImplementedError

    def _write_dlq(self, ev: Event, topic: str, error: str) -> None:  # pragma: no cover
        raise NotImplementedError


class NullSink(BaseSink):
    """Validates and counts, writes nothing. For quick checks and benchmarking the generator."""

    def _write(self, topic, key, value, stream, schema=None):
        pass

    def _write_dlq(self, ev, topic, error):
        pass


class JsonlSink(BaseSink):
    """One .jsonl file per topic. Lets you inspect the data without running Kafka."""

    def __init__(self, topics: dict[str, str], out_dir: Path):
        super().__init__(topics)
        out_dir.mkdir(parents=True, exist_ok=True)
        self._files = {t: open(out_dir / f"{t}.jsonl", "w", encoding="utf-8") for t in topics.values()}

    def _write(self, topic, key, value, stream, schema=None):
        self._files[topic].write(json.dumps({"key": key, "value": value}) + "\n")

    def _write_dlq(self, ev, topic, error):
        self._files[self.topics["dlq"]].write(json.dumps(dlq_payload(ev, topic, error), default=str) + "\n")

    def close(self):
        for fh in self._files.values():
            fh.close()


class KafkaSink(BaseSink):
    """Avro-serialised records to Redpanda, schemas registered in the Schema Registry."""

    def __init__(self, topics: dict[str, str], bootstrap: str, registry_url: str):
        super().__init__(topics)
        from confluent_kafka import Producer
        from confluent_kafka.schema_registry import SchemaRegistryClient
        from confluent_kafka.schema_registry.avro import AvroSerializer
        from confluent_kafka.serialization import MessageField, SerializationContext, StringSerializer

        self._ctx, self._field = SerializationContext, MessageField
        registry = SchemaRegistryClient({"url": registry_url})
        # One serializer per contract VERSION. auto.register is off: producers may only write with
        # contracts already registered (and compatibility-checked) by `make schemas`.
        self._serializers = {
            name: AvroSerializer(registry, load_schema_str(name), conf={"auto.register.schemas": False})
            for name in ALL_SCHEMAS
        }
        self._key = StringSerializer("utf_8")
        self.producer = Producer(
            {
                "bootstrap.servers": bootstrap,
                "client.id": "nightswatch-simulator",
                "enable.idempotence": True,  # no duplicates from producer retries
                "acks": "all",
                "linger.ms": 25,  # batch for throughput
                "batch.size": 262144,
                "compression.type": "lz4",
                "queue.buffering.max.messages": 500000,
            }
        )
        self.delivery_errors = 0
        self._preflight(registry, bootstrap, registry_url)

    def _preflight(self, registry, bootstrap: str, registry_url: str) -> None:
        """Fail fast with a helpful message instead of a stack trace if the stack isn't up."""
        try:
            md = self.producer.list_topics(timeout=5)
        except Exception as exc:
            raise SystemExit(f"Can't reach Redpanda at {bootstrap} ({exc}). Is it running? Try: make up") from None
        missing = [t for t in self.topics.values() if t not in md.topics]
        if missing:
            raise SystemExit(f"Topics missing: {', '.join(missing)}. Run: make topics")
        try:
            subjects = set(registry.get_subjects())
        except Exception as exc:
            raise SystemExit(f"Can't reach the Schema Registry at {registry_url} ({exc}). Try: make up") from None
        unregistered = [t for s, t in self.topics.items() if s != "dlq" and f"{t}-value" not in subjects]
        if unregistered:
            raise SystemExit(f"Contracts not registered for: {', '.join(unregistered)}. Run: make schemas")

    def _on_delivery(self, err, _msg):
        if err is not None:
            self.delivery_errors += 1

    def _produce(self, topic: str, key: bytes, value: bytes, headers=None) -> None:
        while True:
            try:
                self.producer.produce(topic, key=key, value=value, headers=headers, on_delivery=self._on_delivery)
                return
            except BufferError:  # local queue full: let it drain, then retry
                self.producer.poll(0.05)

    def _write(self, topic, key, value, stream, schema=None):
        payload = self._serializers[schema or SCHEMA_FILES[stream]](value, self._ctx(topic, self._field.VALUE))
        self._produce(topic, self._key(key), payload)

    def _write_dlq(self, ev, topic, error):
        body = json.dumps(dlq_payload(ev, topic, error), default=str).encode()
        self._produce(
            self.topics["dlq"],
            self._key(ev.key),
            body,
            headers=[("error", error.encode()[:200]), ("original_topic", topic.encode())],
        )

    def poll(self):
        self.producer.poll(0)

    def close(self):
        remaining = self.producer.flush(30)
        if remaining:
            print(f"WARNING: {remaining} messages not delivered before shutdown")
        if self.delivery_errors:
            print(f"WARNING: {self.delivery_errors} delivery errors")
