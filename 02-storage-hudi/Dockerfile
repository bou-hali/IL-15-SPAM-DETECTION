FROM python:3.11-slim-bookworm

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    SPARK_IVY_DIR=/opt/ivy2 \
    PYTHONPATH=/workspace/02-storage-hudi

# Install OpenJDK 17 + minimal utilities
RUN apt-get update && apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        procps \
        curl \
    && ln -s /usr/lib/jvm/java-17-openjdk-* /usr/lib/jvm/java-17-openjdk \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"

WORKDIR /workspace/02-storage-hudi

COPY requirements.txt /tmp/requirements.txt
COPY pyspark-3.5.1.tar.gz /tmp/pyspark-3.5.1.tar.gz

RUN echo "dd6569e547365eadc4f887bf57f153e4d582a68c4b490de475d55b9981664910  /tmp/pyspark-3.5.1.tar.gz" | sha256sum -c - \
    && pip install --no-cache-dir /tmp/pyspark-3.5.1.tar.gz \
    && grep -v '^pyspark==' /tmp/requirements.txt > /tmp/requirements-rest.txt \
    && pip install --no-cache-dir --default-timeout=1000 --retries 10 -r /tmp/requirements-rest.txt \
    && rm -f /tmp/requirements.txt /tmp/requirements-rest.txt /tmp/pyspark-3.5.1.tar.gz

# Pre-download Hudi 0.15.0 + Spark-Kafka 3.5.1 Maven JARs into /opt/ivy2
RUN mkdir -p /opt/ivy2 && python3 -c "\
from pyspark.sql import SparkSession; \
spark = SparkSession.builder \
    .appName('preload-jars') \
    .master('local[1]') \
    .config('spark.jars.ivy', '/opt/ivy2') \
    .config('spark.jars.packages', 'org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1') \
    .config('spark.ui.enabled', 'false') \
    .getOrCreate(); \
spark.stop()"

CMD ["sleep", "infinity"]
