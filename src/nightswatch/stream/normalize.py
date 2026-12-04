"""Stage 2 transformations: four messy raw log formats -> one clean, enriched event schema.

Everything here is a plain DataFrame -> DataFrame function, so it works identically on a
streaming DataFrame (in the job) and a batch DataFrame (in the tests).

Input to the `unify_*` functions: the decoded Avro fields as top-level columns, plus Kafka
metadata columns `kafka_topic`, `kafka_partition`, `kafka_offset`, `ingest_time`.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

# ---------------------------------------------------------------------------------------------
# The clean event contract (silver layer). One wide, sparse schema for every event type, so
# downstream detection can look at "everything device X did" in a single table.
# ---------------------------------------------------------------------------------------------
BASE_FIELDS: list[tuple[str, T.DataType]] = [
    ("event_id", T.StringType()),
    ("event_type", T.StringType()),  # auth | network | dns | file
    ("event_time", T.TimestampType()),  # UTC, parsed from the source's own format
    ("ts_format", T.StringType()),  # which raw timestamp format it arrived in
    ("log_source", T.StringType()),
    ("src_ip", T.StringType()),
    ("src_host", T.StringType()),  # canonical, e.g. FIN-L042
    ("src_internal", T.BooleanType()),
    ("src_asset_type", T.StringType()),  # laptop | server | null (unknown / external)
    ("src_owner", T.StringType()),
    ("src_dept", T.StringType()),
    ("user", T.StringType()),  # canonical, e.g. jsmith
    ("user_known", T.BooleanType()),  # exists in the staff directory?
    ("user_dept", T.StringType()),
    ("dst_ip", T.StringType()),
    ("dst_host", T.StringType()),
    ("dst_port", T.IntegerType()),
    ("dst_internal", T.BooleanType()),
    ("protocol", T.StringType()),
    ("bytes_out", T.LongType()),
    ("bytes_in", T.LongType()),
    ("duration_ms", T.LongType()),
    ("auth_method", T.StringType()),
    ("auth_outcome", T.StringType()),
    ("failure_reason", T.StringType()),
    ("dns_query", T.StringType()),
    ("dns_qtype", T.StringType()),
    ("dns_rcode", T.StringType()),
    ("dns_answer", T.StringType()),
    ("file_share", T.StringType()),
    ("file_path", T.StringType()),
    ("file_action", T.StringType()),
    ("file_bytes", T.LongType()),
    ("kafka_topic", T.StringType()),
    ("kafka_partition", T.IntegerType()),
    ("kafka_offset", T.LongType()),
    ("ingest_time", T.TimestampType()),  # when Kafka received it (wall clock)
]

# Fields added after the first release, oldest first. Always appended at the END of every schema:
# that's where Iceberg puts a column added to an existing table, so new and evolved tables match.
EVOLVED_FIELDS: list[tuple[str, T.DataType]] = [
    ("app_protocol", T.StringType()),  # network_flow v2 (firewall upgrade); null for v1 and non-network
]

UNIFIED_FIELDS = BASE_FIELDS + EVOLVED_FIELDS
UNIFIED_COLUMNS = [name for name, _ in UNIFIED_FIELDS]
_TYPES = dict(UNIFIED_FIELDS)

DOMAIN_SUFFIX = r"(?i)\.meridian\.local$"


# ---------------------------------------------------------------------------------------------
# Identity normalisation
# ---------------------------------------------------------------------------------------------
def norm_host(c: Column) -> Column:
    """fin-l042.meridian.local / fin-l042 / FIN-L042  ->  FIN-L042"""
    return F.upper(F.trim(F.regexp_replace(c, DOMAIN_SUFFIX, "")))


def norm_user(c: Column) -> Column:
    r"""MERIDIAN\JSMITH / jsmith@meridian.local / Jsmith  ->  jsmith"""
    stripped = F.regexp_replace(F.regexp_replace(c, r"(?i)^meridian\\", ""), r"(?i)@meridian\.local$", "")
    return F.lower(F.trim(stripped))


# ---------------------------------------------------------------------------------------------
# Timestamp normalisation: detect the format from the value itself, then parse it to UTC
# ---------------------------------------------------------------------------------------------
_RX_EPOCH_MS = r"^\d{13}$"
_RX_ISO_OFFSET = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?([+-]\d{2}:\d{2}|Z)$"
_RX_NAIVE = r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$"
_RX_SYSLOG = r"^[A-Z][a-z]{2} +\d{1,2} \d{2}:\d{2}:\d{2}$"


def ts_format(c: Column) -> Column:
    return (
        F.when(c.rlike(_RX_EPOCH_MS), "epoch_ms")
        .when(c.rlike(_RX_ISO_OFFSET), "iso8601_offset")
        .when(c.rlike(_RX_NAIVE), "naive_local")
        .when(c.rlike(_RX_SYSLOG), "syslog")
        .otherwise("unknown")
    )


def parse_ts(c: Column, local_tz: str, syslog_year: int) -> Column:
    """Any of the four source formats -> a UTC timestamp (null if unparseable)."""
    syslog_text = F.concat(F.lit(f"{syslog_year} "), F.regexp_replace(c, " +", " "))
    return (
        F.when(c.rlike(_RX_EPOCH_MS), F.timestamp_millis(c.cast("long")))
        .when(c.rlike(_RX_ISO_OFFSET), c.cast("timestamp"))
        .when(c.rlike(_RX_NAIVE), F.to_utc_timestamp(F.to_timestamp(c, "yyyy-MM-dd HH:mm:ss"), local_tz))
        .when(c.rlike(_RX_SYSLOG), F.to_utc_timestamp(F.to_timestamp(syslog_text, "yyyy MMM d HH:mm:ss"), local_tz))
    )


# ---------------------------------------------------------------------------------------------
# Per-source mapping into the unified shape (before enrichment)
# ---------------------------------------------------------------------------------------------
def _select(df: DataFrame, event_type: str, mapping: dict[str, Column], local_tz: str, syslog_year: int) -> DataFrame:
    cols = {
        "event_id": F.col("event_id"),
        "event_type": F.lit(event_type),
        "event_time": parse_ts(F.col("ts"), local_tz, syslog_year),
        "ts_format": ts_format(F.col("ts")),
        "kafka_topic": F.col("kafka_topic"),
        "kafka_partition": F.col("kafka_partition"),
        "kafka_offset": F.col("kafka_offset"),
        "ingest_time": F.col("ingest_time"),
        **mapping,
    }
    # Raw (pre-enrichment) helper columns, resolved and dropped in enrich().
    extra = ["_src_host_raw", "_dst_host_raw", "_user_raw"]
    out = [
        (cols.get(name, F.lit(None)).cast(_TYPES[name])).alias(name)
        for name in UNIFIED_COLUMNS
        if name not in ("src_host", "dst_host", "user")
    ]
    out += [cols.get(name, F.lit(None)).cast("string").alias(name) for name in extra]
    return df.select(*out)


def unify_auth(df: DataFrame, local_tz: str, syslog_year: int) -> DataFrame:
    return _select(
        df,
        "auth",
        {
            "log_source": F.col("log_source"),
            "src_ip": F.col("src_ip"),
            "_src_host_raw": F.col("src_host"),
            "_dst_host_raw": F.col("dest_host"),
            "_user_raw": F.col("user"),
            "auth_method": F.col("auth_method"),
            "auth_outcome": F.upper(F.col("outcome")),
            "failure_reason": F.col("failure_reason"),
        },
        local_tz,
        syslog_year,
    )


def unify_network(df: DataFrame, local_tz: str, syslog_year: int) -> DataFrame:
    return _select(
        df,
        "network",
        {
            "log_source": F.col("sensor"),
            "src_ip": F.col("src_ip"),
            "_src_host_raw": F.col("src_hostname"),
            "dst_ip": F.col("dst_ip"),
            "dst_port": F.col("dst_port"),
            "protocol": F.upper(F.col("protocol")),
            "bytes_out": F.col("bytes_out"),
            "bytes_in": F.col("bytes_in"),
            "duration_ms": F.col("duration_ms"),
            "app_protocol": F.lower(F.col("app_protocol")),
        },
        local_tz,
        syslog_year,
    )


def unify_dns(df: DataFrame, local_tz: str, syslog_year: int) -> DataFrame:
    return _select(
        df,
        "dns",
        {
            "log_source": F.col("resolver"),
            "src_ip": F.col("client_ip"),
            "dns_query": F.lower(F.col("query")),
            "dns_qtype": F.col("qtype"),
            "dns_rcode": F.col("rcode"),
            "dns_answer": F.col("answer"),
        },
        local_tz,
        syslog_year,
    )


def unify_file(df: DataFrame, local_tz: str, syslog_year: int) -> DataFrame:
    return _select(
        df,
        "file",
        {
            "log_source": F.col("server"),
            "_src_host_raw": F.col("client_host"),
            "_dst_host_raw": F.col("server"),
            "_user_raw": F.col("user"),
            "file_share": F.lower(F.col("share")),
            "file_path": F.col("path"),
            "file_action": F.upper(F.col("action")),
            "file_bytes": F.col("bytes"),
        },
        local_tz,
        syslog_year,
    )


UNIFIERS = {"auth": unify_auth, "network": unify_network, "dns": unify_dns, "file": unify_file}


# ---------------------------------------------------------------------------------------------
# Enrichment from reference data (broadcast joins — the lookup tables are tiny)
# ---------------------------------------------------------------------------------------------
def enrich(df: DataFrame, assets: DataFrame, users: DataFrame) -> DataFrame:
    ip_to_host = assets.select(F.col("ip").alias("_lk_ip"), F.col("hostname").alias("_lk_host"))
    host_attrs = assets.select("hostname", "asset_type", "owner", "dept").dropDuplicates(["hostname"])
    src_attrs = host_attrs.select(
        F.col("hostname").alias("_s_host"),
        F.col("asset_type").alias("_s_type"),
        F.col("owner").alias("_s_owner"),
        F.col("dept").alias("_s_dept"),
    )
    dst_known = host_attrs.select(F.col("hostname").alias("_d_host"), F.lit(True).alias("_d_known"))
    staff = users.select(F.col("username").alias("_u_name"), F.col("dept").alias("_u_dept"))

    src_ip_lk = ip_to_host.select(F.col("_lk_ip").alias("_sip"), F.col("_lk_host").alias("_sip_host"))
    dst_ip_lk = ip_to_host.select(F.col("_lk_ip").alias("_dip"), F.col("_lk_host").alias("_dip_host"))

    out = (
        df.join(F.broadcast(src_ip_lk), F.col("src_ip") == F.col("_sip"), "left")
        # The IP is the most trustworthy identity (hostnames are often missing or mangled).
        .withColumn("src_host", F.coalesce(F.col("_sip_host"), norm_host(F.col("_src_host_raw"))))
        .join(F.broadcast(src_attrs), F.col("src_host") == F.col("_s_host"), "left")
        .join(F.broadcast(dst_ip_lk), F.col("dst_ip") == F.col("_dip"), "left")
        .withColumn("dst_host", F.coalesce(norm_host(F.col("_dst_host_raw")), F.col("_dip_host")))
        .join(F.broadcast(dst_known), F.col("dst_host") == F.col("_d_host"), "left")
        .withColumn("user", norm_user(F.col("_user_raw")))
        .join(F.broadcast(staff), F.col("user") == F.col("_u_name"), "left")
        .withColumn("src_asset_type", F.col("_s_type"))
        .withColumn("src_owner", F.col("_s_owner"))
        .withColumn("src_dept", F.col("_s_dept"))
        .withColumn(
            "src_internal", F.coalesce(F.col("src_ip").startswith("10."), F.lit(False)) | F.col("_s_host").isNotNull()
        )
        .withColumn(
            "dst_internal",
            F.when(F.col("dst_ip").isNull() & F.col("dst_host").isNull(), F.lit(None).cast("boolean")).otherwise(
                F.coalesce(F.col("dst_ip").startswith("10."), F.lit(False)) | F.col("_d_known").isNotNull()
            ),
        )
        .withColumn(
            "user_known",
            F.when(F.col("user").isNull(), F.lit(None).cast("boolean")).otherwise(F.col("_u_name").isNotNull()),
        )
        .withColumn("user_dept", F.col("_u_dept"))
    )
    return out.select(*UNIFIED_COLUMNS)


# ---------------------------------------------------------------------------------------------
# Data quality gate: anything that can't be trusted goes to quarantine, with the reason
# ---------------------------------------------------------------------------------------------
def with_dq(df: DataFrame) -> DataFrame:
    return df.withColumn(
        "dq_error",
        F.when(F.col("event_id").isNull(), F.lit("missing_event_id_or_undecodable"))
        .when(F.col("event_time").isNull(), F.concat(F.lit("unparseable_timestamp:"), F.col("ts_format")))
        .when(F.col("src_ip").isNull() & F.col("src_host").isNull(), F.lit("no_source_identity")),
    )


def normalise(
    raw_by_type: dict[str, DataFrame],
    assets: DataFrame,
    users: DataFrame,
    local_tz: str,
    syslog_year: int,
    watermark: str | None = None,
) -> DataFrame:
    """Unify every source, union them, enrich, and tag data-quality problems.

    If `watermark` is given it is applied to EACH source before the union, not once after it.
    Spark then combines them with the "min" policy: the overall watermark only advances as fast
    as the slowest source. With a single watermark after the union, a small topic that's read to
    the end in one batch (e.g. during a backlog replay) drags the watermark forward and every
    not-yet-read event in the bigger topics is silently dropped as "late". We hit exactly that.
    """
    unified = None
    for event_type, df in raw_by_type.items():
        part = UNIFIERS[event_type](df, local_tz, syslog_year)
        if watermark:
            part = part.withWatermark("event_time", watermark)
        unified = part if unified is None else unified.unionByName(part)
    return with_dq(enrich(unified, assets, users))


def avro_to_struct(schema: dict) -> T.StructType:
    """Minimal Avro record -> Spark StructType (enough for our flat raw contracts)."""
    prim = {
        "string": T.StringType(),
        "int": T.IntegerType(),
        "long": T.LongType(),
        "boolean": T.BooleanType(),
        "double": T.DoubleType(),
    }
    fields = []
    for f in schema["fields"]:
        t = f["type"]
        nullable = isinstance(t, list)
        if nullable:
            t = next(x for x in t if x != "null")
        fields.append(T.StructField(f["name"], prim[t], nullable))
    return T.StructType(fields)
