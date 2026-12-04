# Night's Watch Spark image: official Apache Spark 3.5 (Apple Silicon + Intel), plus our
# Python deps and the Kafka/Avro connector jars baked in, so the stream starts in seconds
# and works offline after the first build.
FROM spark:3.5.8-java17-python3

USER root

RUN pip install --no-cache-dir "PyYAML==6.0.2" "Faker==30.8.2" "fastavro==1.9.7" "pytest==8.3.3"

# Make `import pyspark` work for plain `python3` (not just spark-submit).
RUN ln -s "$(ls /opt/spark/python/lib/py4j-*-src.zip | head -n1)" /opt/spark/python/lib/py4j.zip
# Every JVM dependency, in one place: Kafka + Avro connectors (Stage 2), Iceberg + its AWS/S3
# bundle (Stage 3). The job reads SPARK_PACKAGES from the environment.
ENV SPARK_PACKAGES=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8,org.apache.spark:spark-avro_2.12:3.5.8,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.1,org.apache.iceberg:iceberg-aws-bundle:1.10.1
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j.zip:/opt/nightswatch/src \
    SPARK_IVY_DIR=/opt/ivy \
    PYTHONUNBUFFERED=1 \
    TZ=UTC

# Resolve all jars once, at build time, into the image's Ivy cache.
COPY warm_jars.py /tmp/warm_jars.py
RUN python3 /tmp/warm_jars.py && rm /tmp/warm_jars.py \
    && python3 -c "import pyspark, yaml, faker, fastavro; print('pyspark', pyspark.__version__)"

RUN mkdir -p /opt/nightswatch/checkpoints
WORKDIR /opt/nightswatch
