"""Spark + Iceberg wiring shared by the streaming job and the lakehouse tools."""

from __future__ import annotations

import json
import os
import time
import urllib.request

from pyspark.sql import SparkSession

# Fallback for running outside the image (tests). In the container, SPARK_PACKAGES comes from the
# Dockerfile, the single source of truth.
DEFAULT_PACKAGES = ",".join(
    [
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8",
        "org.apache.spark:spark-avro_2.12:3.5.8",
        "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.1",
        "org.apache.iceberg:iceberg-aws-bundle:1.10.1",
    ]
)


def iceberg_conf(lake: dict) -> dict[str, str]:
    """Spark settings that register the Iceberg REST catalog as `<lake.catalog>`."""
    c = f"spark.sql.catalog.{lake['catalog']}"
    return {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        c: "org.apache.iceberg.spark.SparkCatalog",
        f"{c}.type": "rest",
        f"{c}.uri": lake["uri"],
        f"{c}.warehouse": lake["warehouse"],
        f"{c}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        f"{c}.s3.endpoint": lake["s3_endpoint"],
        f"{c}.s3.path-style-access": "true",
        f"{c}.client.region": os.environ.get("AWS_REGION", "us-east-1"),
        "spark.sql.defaultCatalog": lake["catalog"],
    }


def wait_for_catalog(uri: str, timeout_s: float = 90) -> None:
    """The REST catalog is a JVM that takes a few seconds to start; don't race it."""
    deadline, last = time.time() + timeout_s, None
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(f"{uri.rstrip('/')}/v1/config", timeout=3) as r:
                json.load(r)
                return
        except Exception as exc:  # noqa: BLE001 - any failure means "not ready yet"
            last = exc
            time.sleep(2)
    raise SystemExit(f"Iceberg REST catalog at {uri} not reachable after {timeout_s:.0f}s ({last}). Try: make lake-up")


def lake_session(
    cfg: dict, app: str, master: str | None = None, extra: dict | None = None, log_level: str = "ERROR"
) -> SparkSession:
    """A SparkSession with Kafka, Avro and Iceberg available, catalog ready.

    Tools log at ERROR: at WARN, routine events look like failures, e.g. Iceberg retrying a commit
    that lost an optimistic-concurrency race with the live stream (expected, and handled).
    """
    lake = cfg["lake"]
    wait_for_catalog(lake["uri"])
    b = (
        SparkSession.builder.appName(app)
        .master(master or os.environ.get("SPARK_MASTER", "local[4]"))
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.jars.packages", os.environ.get("SPARK_PACKAGES", DEFAULT_PACKAGES))
        .config("spark.jars.ivy", os.environ.get("SPARK_IVY_DIR", "/opt/ivy"))
        .config("spark.sql.session.timeZone", "UTC")
    )
    for k, v in {**iceberg_conf(lake), **(extra or {})}.items():
        b = b.config(k, v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel(log_level)
    return spark
