"""Download every JVM dependency (SPARK_PACKAGES) into /opt/ivy during `docker build`."""

import os

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.master("local[1]")
    .config("spark.jars.packages", os.environ["SPARK_PACKAGES"])
    .config("spark.jars.ivy", "/opt/ivy")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.stop()
print("jars cached in /opt/ivy")
