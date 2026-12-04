"""Download the Kafka + Avro connectors into /opt/ivy during `docker build`."""
from pyspark.sql import SparkSession

PACKAGES = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8,org.apache.spark:spark-avro_2.12:3.5.8"
spark = (SparkSession.builder.master("local[1]").config("spark.jars.packages", PACKAGES)
         .config("spark.jars.ivy", "/opt/ivy").config("spark.ui.enabled", "false").getOrCreate())
spark.stop()
print("connector jars cached in /opt/ivy")
