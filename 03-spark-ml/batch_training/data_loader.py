"""Hudi Silver reader, schema inspector, and strict supervised label filtering."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from configs.ml_config import EXPECTED_SILVER_SCHEMA, LABEL_TO_INDEX, VALID_LABELS


def hudi_table_exists(base_path: str) -> bool:
    """Return True if an Apache Hudi table (.hoodie/hoodie.properties) exists at base_path."""
    return (Path(base_path) / ".hoodie" / "hoodie.properties").is_file()


def read_silver_hudi(
    spark: SparkSession,
    silver_base_path: str,
    begin_instant: str | None = None,
    end_instant: str | None = None,
) -> DataFrame:
    """Read silver_messages from Apache Hudi (snapshot by default, or incremental if begin_instant is set)."""
    if not hudi_table_exists(silver_base_path):
        raise FileNotFoundError(
            f"Silver Hudi table not found at '{silver_base_path}' "
            "(missing .hoodie/hoodie.properties)."
        )

    reader = spark.read.format("hudi")
    if begin_instant:
        reader = reader.option("hoodie.datasource.query.type", "incremental").option(
            "hoodie.datasource.read.begin.instanttime", begin_instant
        )
        if end_instant:
            reader = reader.option("hoodie.datasource.read.end.instanttime", end_instant)

    return reader.load(silver_base_path)


def inspect_silver_schema(
    df: DataFrame,
    expected_schema: StructType = EXPECTED_SILVER_SCHEMA,
) -> Dict[str, Any]:
    """Compare the actual Hudi Silver DataFrame schema against EXPECTED_SILVER_SCHEMA."""
    hudi_metadata_columns: List[str] = []
    business_fields: Dict[str, Dict[str, Any]] = {}

    for field in df.schema.fields:
        if field.name.startswith("_hoodie_"):
            hudi_metadata_columns.append(field.name)
        else:
            business_fields[field.name] = {
                "type": field.dataType.simpleString(),
                "nullable": field.nullable,
            }

    expected_fields = {
        field.name: {
            "type": field.dataType.simpleString(),
            "nullable": field.nullable,
        }
        for field in expected_schema.fields
    }

    missing_columns = [name for name in expected_fields if name not in business_fields]
    extra_columns = [name for name in business_fields if name not in expected_fields]
    type_mismatches = {
        name: {
            "expected": expected_fields[name]["type"],
            "actual": business_fields[name]["type"],
        }
        for name in expected_fields
        if name in business_fields
        and business_fields[name]["type"] != expected_fields[name]["type"]
    }
    nullable_mismatches = {
        name: {
            "expected": expected_fields[name]["nullable"],
            "actual": business_fields[name]["nullable"],
        }
        for name in expected_fields
        if name in business_fields
        and business_fields[name]["nullable"] != expected_fields[name]["nullable"]
    }

    return {
        "matches_expected_types": not missing_columns and not extra_columns and not type_mismatches,
        "business_columns": list(business_fields.keys()),
        "hudi_metadata_columns": hudi_metadata_columns,
        "actual_schema": business_fields,
        "missing_columns": missing_columns,
        "extra_columns": extra_columns,
        "type_mismatches": type_mismatches,
        "nullable_mismatches": nullable_mismatches,
    }


def filter_labeled_silver(df: DataFrame) -> DataFrame:
    """Keep strictly labeled records (is_labeled=true, label in {'spam','ham'}, non-empty text).

    Unlabeled messages (e.g. Enron emails with label=NULL) and unexpected labels are excluded.
    Adds normalized `label` (trimmed lowercase) and numeric `label_index` (ham=0.0, spam=1.0).
    """
    normalized_label = F.lower(F.trim(F.col("label")))

    filtered = (
        df.filter(F.col("is_labeled") == F.lit(True))
        .filter(F.col("label").isNotNull())
        .filter(normalized_label.isin(list(VALID_LABELS)))
        .filter(F.col("text").isNotNull() & (F.length(F.trim(F.col("text"))) > 0))
        .withColumn("label", normalized_label)
        .withColumn(
            "label_index",
            F.when(F.col("label") == F.lit("spam"), F.lit(LABEL_TO_INDEX["spam"]))
            .otherwise(F.lit(LABEL_TO_INDEX["ham"]))
            .cast("double"),
        )
    )
    return filtered
