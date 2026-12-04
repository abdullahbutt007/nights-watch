"""Prove Stage 2 worked: compare everything that went in (raw) with everything that came out (clean).

    python -m nightswatch.tools.verify_stage2          (or: make verify)

Reads every raw topic (Avro) and the clean topic (JSON) end to end and checks that:
  * every distinct raw event appears exactly once in clean (duplicates removed, nothing lost)
  * every timestamp parsed, every identity is canonical, internal devices are resolved
"""

from __future__ import annotations

import io
import json
import time
import urllib.request
import uuid
from collections import Counter

from fastavro import parse_schema, schemaless_reader

from ..config import load_config

RAW = ("auth", "network", "dns", "file")


def read_topic(bootstrap: str, topic: str, decode, label: str):
    """Yield decoded values from the start of a topic up to its current end, then stop."""
    from confluent_kafka import Consumer, TopicPartition

    c = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"verify-{uuid.uuid4().hex[:8]}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    meta = c.list_topics(topic, timeout=10).topics[topic]
    ends, parts = {}, []
    for p in meta.partitions:
        lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        if hi > lo:
            ends[p] = hi
            parts.append(TopicPartition(topic, p, lo))
    total = sum(ends[p.partition] - p.offset for p in parts)
    if not parts:
        c.close()
        return
    c.assign(parts)
    done, n, t0, idle = set(), 0, time.time(), 0
    while len(done) < len(ends) and idle < 10:
        batch = c.consume(5000, timeout=2.0)
        idle = 0 if batch else idle + 1
        for msg in batch:
            if msg.error():
                continue
            if msg.offset() >= ends[msg.partition()] - 1:
                done.add(msg.partition())
            if msg.offset() < ends[msg.partition()]:
                n += 1
                yield decode(msg.value())
        print(f"\r  reading {label:<22} {n:>9,} / {total:,}", end="", flush=True)
    print(f"\r  read    {label:<22} {n:>9,} in {time.time() - t0:5.1f}s", flush=True)
    c.close()


def main() -> int:
    cfg = load_config()
    k = cfg["kafka"]
    bootstrap = k["bootstrap_servers"]
    print("Night's Watch — Stage 2 verification\n")

    raw_ids: Counter = Counter()
    raw_by_type: Counter = Counter()
    writers: dict[int, object] = {}

    def writer_schema(schema_id: int):
        """The exact schema that wrote a message, fetched from the registry by id (cached)."""
        if schema_id not in writers:
            url = f"{k['schema_registry_url'].rstrip('/')}/schemas/ids/{schema_id}"
            with urllib.request.urlopen(url, timeout=10) as r:
                writers[schema_id] = parse_schema(json.loads(json.load(r)["schema"]))
        return writers[schema_id]

    def decode(v: bytes) -> str:
        # Confluent framing: magic byte, 4-byte schema id, then the Avro body.
        return schemaless_reader(io.BytesIO(v[5:]), writer_schema(int.from_bytes(v[1:5], "big")))["event_id"]

    for stream in RAW:
        for event_id in read_topic(bootstrap, k["topics"][stream], decode, k["topics"][stream]):
            raw_ids[event_id] += 1
            raw_by_type[stream] += 1

    clean_ids: Counter = Counter()
    checks: Counter = Counter()
    by_type: Counter = Counter()
    formats: Counter = Counter()
    for ev in read_topic(bootstrap, "nw.events.clean", json.loads, "nw.events.clean"):
        clean_ids[ev["event_id"]] += 1
        by_type[ev["event_type"]] += 1
        formats[ev["ts_format"]] += 1
        checks["no_event_time"] += ev.get("event_time") is None
        u = ev.get("user")
        checks["non_canonical_user"] += bool(u) and (u != u.lower() or "\\" in u or "@" in u)
        h = ev.get("src_host")
        checks["non_canonical_host"] += bool(h) and (h != h.upper() or "." in h)
        checks["internal_ip_unresolved"] += (ev.get("src_ip") or "").startswith("10.") and not h
    quarantined = sum(1 for _ in read_topic(bootstrap, "nw.events.quarantine", lambda v: 1, "nw.events.quarantine"))

    raw_total, raw_distinct = sum(raw_ids.values()), len(raw_ids)
    missing = len(set(raw_ids) - set(clean_ids))
    extra = len(set(clean_ids) - set(raw_ids))
    dup_out = sum(1 for c in clean_ids.values() if c > 1)

    print("\n" + "=" * 66)
    print(f"  Raw messages in               {raw_total:>12,}")
    print(f"  Duplicate deliveries          {raw_total - raw_distinct:>12,}   (same event_id sent twice)")
    print(f"  Distinct raw events           {raw_distinct:>12,}")
    print(f"  Clean events out              {sum(clean_ids.values()):>12,}")
    print(f"  Quarantined                   {quarantined:>12,}")
    print("-" * 66)
    print("  By type:  " + "  ".join(f"{t} {by_type[t]:,}" for t in RAW))
    print("  Timestamp formats normalised: " + ", ".join(f"{f} {n:,}" for f, n in formats.most_common()))
    print("-" * 66)

    results = [
        ("Every distinct raw event present in clean", missing == 0, f"{missing:,} missing"),
        ("No duplicates in clean", dup_out == 0, f"{dup_out:,} duplicated ids"),
        ("No events invented", extra == 0, f"{extra:,} unknown ids"),
        ("Every timestamp parsed to UTC", checks["no_event_time"] == 0, f"{checks['no_event_time']:,} null"),
        ("All usernames canonical", checks["non_canonical_user"] == 0, f"{checks['non_canonical_user']:,} bad"),
        ("All hostnames canonical", checks["non_canonical_host"] == 0, f"{checks['non_canonical_host']:,} bad"),
        (
            "All internal IPs resolved to a device",
            checks["internal_ip_unresolved"] == 0,
            f"{checks['internal_ip_unresolved']:,} unresolved",
        ),
    ]
    for name, ok, detail in results:
        print(f"  {'PASS' if ok else 'FAIL'}  {name}" + ("" if ok else f"  ({detail})"))
    print("=" * 66)
    if missing and not extra and not dup_out:
        print("  Missing events usually mean the stream is still catching up — wait a minute and re-run.")
    return 0 if all(ok for _, ok, _ in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
