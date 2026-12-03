"""Shared pytest fixtures for the 02-storage-hudi test suite."""

from __future__ import annotations

import pytest

from configs.spark_config import create_spark_session


@pytest.fixture(scope="session")
def spark():
    """Single session-wide SparkSession loaded with both Hudi 0.15.0 and Kafka 3.5.1 JARs."""
    session = create_spark_session("il15-storage-pytest-suite", include_kafka=True)
    yield session
    session.stop()
