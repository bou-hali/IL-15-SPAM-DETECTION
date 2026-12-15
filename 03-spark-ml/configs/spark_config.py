"""SparkSession factory configured for Spark 3.5.1, Apache Hudi 0.15.0, Kafka, and Java 17."""

from __future__ import annotations

import os
from pathlib import Path

from pyspark.sql import SparkSession

HUDI_MAVEN_PACKAGE = "org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0"
KAFKA_MAVEN_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"

# Required on Java 17+ so Hudi 0.15.0 / Hadoop / Kryo can access JDK internals cleanly
JAVA_17_OPENS_OPTIONS = " ".join(
    [
        "--add-opens=java.base/java.lang=ALL-UNNAMED",
        "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
        "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
        "--add-opens=java.base/java.io=ALL-UNNAMED",
        "--add-opens=java.base/java.net=ALL-UNNAMED",
        "--add-opens=java.base/java.nio=ALL-UNNAMED",
        "--add-opens=java.base/java.util=ALL-UNNAMED",
        "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
        "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
        "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
        "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
        "--add-exports=java.base/sun.nio.ch=ALL-UNNAMED",
    ]
)


def create_spark_session(
    app_name: str = "IL15-Spark-ML",
    master: str | None = None,
    include_kafka: bool = False,
    shuffle_partitions: int = 4,
    extra_configs: dict[str, str] | None = None,
) -> SparkSession:
    """Create or retrieve a SparkSession configured with Apache Hudi 0.15.0 and optional Kafka."""
    packages = [HUDI_MAVEN_PACKAGE]
    if include_kafka:
        packages.append(KAFKA_MAVEN_PACKAGE)

    spark_master = (
        master
        or os.getenv("SPARK_MASTER")
        or os.getenv("SPARK_MASTER_URL")
        or "local[2]"
    )
    network_timeout = os.getenv("SPARK_NETWORK_TIMEOUT", "300s")

    builder = (
        SparkSession.builder.appName(app_name)
        .master(spark_master)
        .config("spark.jars.packages", ",".join(packages))
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
        .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.hudi.catalog.HoodieCatalog",
        )
        .config("spark.driver.extraJavaOptions", JAVA_17_OPENS_OPTIONS)
        .config("spark.executor.extraJavaOptions", JAVA_17_OPENS_OPTIONS)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.network.timeout", network_timeout)
        .config("spark.ui.enabled", os.getenv("SPARK_UI_ENABLED", "false"))
    )

    if spark_master.startswith("local"):
        # Local mode runs driver and executor in the same JVM/container; bind to loopback
        # to avoid Netty timeouts on Docker bridge interfaces.
        builder = builder.config(
            "spark.driver.host", os.getenv("SPARK_DRIVER_HOST", "127.0.0.1")
        ).config(
            "spark.driver.bindAddress", os.getenv("SPARK_DRIVER_BIND_ADDRESS", "127.0.0.1")
        )
    else:
        if os.getenv("SPARK_DRIVER_HOST"):
            builder = builder.config("spark.driver.host", os.getenv("SPARK_DRIVER_HOST"))
        if os.getenv("SPARK_DRIVER_BIND_ADDRESS"):
            builder = builder.config(
                "spark.driver.bindAddress", os.getenv("SPARK_DRIVER_BIND_ADDRESS")
            )

    ivy_cache = os.getenv("SPARK_IVY_DIR") or (
        "/opt/ivy2" if Path("/opt/ivy2").exists() else None
    )
    if ivy_cache:
        builder = builder.config("spark.jars.ivy", ivy_cache)

    if extra_configs:
        for key, value in extra_configs.items():
            builder = builder.config(key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark
