FROM python:3.11-slim-bookworm

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    SPARK_IVY_DIR=/opt/ivy2 \
    PYTHONPATH=/workspace/03-spark-ml

# Install OpenJDK 17 + minimal utilities (aligned with 02-storage-hudi)
RUN apt-get -o Acquire::Check-Valid-Until=false -o Acquire::Check-Date=false update \
    && apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        procps \
        curl \
    && ln -s /usr/lib/jvm/java-17-openjdk-* /usr/lib/jvm/java-17-openjdk \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"

WORKDIR /workspace/03-spark-ml

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --default-timeout=600 --retries=5 -r /tmp/requirements.txt && rm -f /tmp/requirements.txt


# Pre-download Apache Hudi 0.15.0 + Spark Kafka Connector 3.5.1
# Compatible with Spark 3.5.1 and Scala 2.12

RUN mkdir -p /opt/ivy2 && python3 -c "\
from pyspark.sql import SparkSession; \
spark = SparkSession.builder \
    .appName('preload-hudi-kafka-jars') \
    .master('local[1]') \
    .config('spark.jars.ivy', '/opt/ivy2') \
    .config('spark.jars.packages', \
        'org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1') \
    .config('spark.ui.enabled', 'false') \
    .getOrCreate(); \
spark.stop()"


CMD ["sleep", "infinity"]
