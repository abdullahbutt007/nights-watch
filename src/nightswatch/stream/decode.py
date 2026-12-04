"""Decode Confluent-framed Avro with the schema version that WROTE each message.

Avro binary isn't self-describing: the bytes only make sense next to the exact writer schema.
Decoding a v1 message with the v2 schema reads past the end of the record (garbage or failure).
Each message names its writer in a 4-byte schema id after the magic byte, so we:

  1. ask the Schema Registry for every version of the topic's subject (id -> schema),
  2. decode each message only with the version whose id matches,
  3. project every version onto the latest field list (fields a version lacks become null).

An id the job doesn't know (a version registered after it started) decodes to nulls, which the
data-quality gate quarantines rather than guessing. `make schemas` registers versions BEFORE
producers use them, and a restart picks them up.
"""

from __future__ import annotations

import json
import urllib.error
import urllib.request
from collections.abc import Callable

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from .normalize import avro_to_struct

Decoder = Callable[[Column, str], Column]  # (avro body, writer schema json) -> struct column


def schema_id(value: Column) -> Column:
    """Confluent wire format: magic byte 0, then a 4-byte big-endian schema id. Null if not Avro."""
    header_hex = F.hex(F.substring(value, 2, 4))
    return F.when(F.substring(value, 1, 1) == F.expr("X'00'"), F.conv(header_hex, 16, 10).cast("int"))


def registry_versions(registry_url: str, subject: str, timeout: float = 5) -> list[tuple[int, int, str]]:
    """[(version, schema id, schema json)] oldest first; [] if the subject doesn't exist (yet)."""

    def get(path: str):
        with urllib.request.urlopen(f"{registry_url.rstrip('/')}{path}", timeout=timeout) as r:
            return json.load(r)

    try:
        versions = get(f"/subjects/{subject}/versions")
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return []
        raise
    out = []
    for v in sorted(versions):
        meta = get(f"/subjects/{subject}/versions/{v}")
        out.append((int(meta["version"]), int(meta["id"]), meta["schema"]))
    return out


def decode_all_versions(
    df: DataFrame,
    value_col: str,
    versions: list[tuple[int | None, str]],
    latest_schema_json: str,
    decode: Decoder,
) -> DataFrame:
    """Add one column per field of the LATEST schema, decoded with each message's own writer schema.

    `versions` = [(schema id, writer schema json)]. An id of None means "use for every message"
    (fallback when the registry has nothing yet). Two projections on purpose: decode each message
    once into a per-version struct, then pick fields. Spark won't collapse them, because that
    would repeat the expensive decode once per field.
    """
    latest = avro_to_struct(json.loads(latest_schema_json))
    sid = schema_id(F.col(value_col))
    body = F.expr(f"substring({value_col}, 6, length({value_col}) - 5)")

    structs, fields_by_version = [], []
    for i, (vid, writer_json) in enumerate(versions):
        struct = decode(body, writer_json)
        structs.append((struct if vid is None else F.when(sid == F.lit(vid), struct)).alias(f"_v{i}"))
        fields_by_version.append({f["name"] for f in json.loads(writer_json)["fields"]})
    stage = df.select("*", sid.alias("_schema_id"), *structs)

    out = []
    for field in latest.fields:
        expr = None
        for i, (vid, _) in enumerate(versions):
            value = (F.col(f"_v{i}").getField(field.name) if field.name in fields_by_version[i] else F.lit(None)).cast(
                field.dataType
            )
            if vid is None:
                expr = value
                break
            expr = (
                F.when(F.col("_schema_id") == F.lit(vid), value)
                if expr is None
                else expr.when(F.col("_schema_id") == F.lit(vid), value)
            )
        out.append(expr.alias(field.name))
    return stage.select(*df.columns, "_schema_id", *out)
