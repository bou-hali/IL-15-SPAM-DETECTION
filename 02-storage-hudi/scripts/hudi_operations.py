"""Reusable Apache Hudi Lakehouse operations (INSERT, UPSERT, Time Travel, Timeline, Clean)."""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path
from typing import Any, Dict, List

from pyspark.sql import DataFrame, SparkSession

from configs.spark_config import create_spark_session
from configs.storage_config import (
    StorageConfig,
    get_bronze_hudi_options,
    get_gold_hudi_options,
    get_silver_hudi_options,
    get_storage_config,
)

logger = logging.getLogger("hudi_operations")
if not logger.handlers:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )


def table_exists(base_path: str) -> bool:
    """Return True if a Hudi table (.hoodie/hoodie.properties) exists at base_path."""
    props_file = Path(base_path) / ".hoodie" / "hoodie.properties"
    return props_file.is_file()


def _resolve_options_for_layer(layer: str, config: StorageConfig, operation: str) -> Dict[str, str]:
    """Return Hudi options matching the requested Medallion layer."""
    if layer == "bronze":
        return get_bronze_hudi_options(config, operation=operation)
    if layer == "silver":
        return get_silver_hudi_options(config, operation=operation)
    if layer == "gold":
        return get_gold_hudi_options(config, operation=operation)
    raise ValueError(f"Unsupported layer '{layer}'. Expected one of: bronze, silver, gold.")


def _resolve_base_path_for_layer(layer: str, config: StorageConfig) -> str:
    """Return base path matching the requested Medallion layer."""
    if layer == "bronze":
        return config.bronze_base_path
    if layer == "silver":
        return config.silver_base_path
    if layer == "gold":
        return config.gold_base_path
    raise ValueError(f"Unsupported layer '{layer}'. Expected one of: bronze, silver, gold.")


def write_hudi_table(
    df: DataFrame,
    base_path: str,
    hudi_options: Dict[str, str],
    mode: str = "append",
) -> None:
    """Write a Spark DataFrame to an Apache Hudi table."""
    Path(base_path).mkdir(parents=True, exist_ok=True)
    effective_mode = mode if table_exists(base_path) else "overwrite"
    df.write.format("hudi").options(**hudi_options).mode(effective_mode).save(base_path)


def insert_records(
    df: DataFrame,
    base_path: str,
    hudi_options: Dict[str, str],
    mode: str = "append",
) -> None:
    """Insert records into a Hudi table using Hudi 'insert' operation."""
    opts = dict(hudi_options)
    opts["hoodie.datasource.write.operation"] = "insert"
    write_hudi_table(df, base_path, opts, mode=mode)


def upsert_records(
    df: DataFrame,
    base_path: str,
    hudi_options: Dict[str, str],
    mode: str = "append",
) -> None:
    """Upsert records into a Hudi table using Hudi 'upsert' operation."""
    opts = dict(hudi_options)
    opts["hoodie.datasource.write.operation"] = "upsert"
    write_hudi_table(df, base_path, opts, mode=mode)


def read_hudi_table(spark: SparkSession, base_path: str) -> DataFrame:
    """Read the latest snapshot of an Apache Hudi table."""
    if not table_exists(base_path):
        raise FileNotFoundError(f"Hudi table not found at: {base_path}")
    return spark.read.format("hudi").load(base_path)


def read_time_travel(spark: SparkSession, base_path: str, as_of_instant: str) -> DataFrame:
    """Read a historical snapshot of a Hudi table as of a specific commit instant."""
    if not table_exists(base_path):
        raise FileNotFoundError(f"Hudi table not found at: {base_path}")
    return spark.read.format("hudi").option("as.of.instant", as_of_instant).load(base_path)


def read_incremental(
    spark: SparkSession,
    base_path: str,
    begin_instant: str,
    end_instant: str | None = None,
) -> DataFrame:
    """Read only records committed after begin_instant (and optionally up to end_instant)."""
    if not table_exists(base_path):
        raise FileNotFoundError(f"Hudi table not found at: {base_path}")
    reader = (
        spark.read.format("hudi")
        .option("hoodie.datasource.query.type", "incremental")
        .option("hoodie.datasource.read.begin.instanttime", begin_instant)
    )
    if end_instant:
        reader = reader.option("hoodie.datasource.read.end.instanttime", end_instant)
    return reader.load(base_path)


def list_commits(base_path: str) -> List[Dict[str, Any]]:
    """List completed Hudi commit instants ordered chronologically."""
    hoodie_dir = Path(base_path) / ".hoodie"
    if not hoodie_dir.is_dir():
        return []
    commits: List[Dict[str, Any]] = []
    for path in sorted(hoodie_dir.glob("*.commit")):
        if path.name.startswith("."):
            continue
        instant = path.name.replace(".commit", "")
        commits.append(
            {
                "instant": instant,
                "file": path.name,
                "size_bytes": path.stat().st_size,
            }
        )
    return commits


def list_cleans(base_path: str) -> List[str]:
    """List completed Hudi .clean instant filenames."""
    hoodie_dir = Path(base_path) / ".hoodie"
    if not hoodie_dir.is_dir():
        return []
    return sorted(
        p.name for p in hoodie_dir.glob("*.clean") if not p.name.startswith(".")
    )


def count_parquet_files(base_path: str) -> int:
    """Count non-metadata Parquet data files currently stored under base_path."""
    root = Path(base_path)
    if not root.is_dir():
        return 0
    return sum(
        1
        for p in root.rglob("*.parquet")
        if ".hoodie" not in p.parts
    )


def get_table_metadata(base_path: str) -> Dict[str, Any]:
    """Inspect .hoodie/hoodie.properties, partitions, commits, and Parquet file counts."""
    if not table_exists(base_path):
        raise FileNotFoundError(f"Hudi table not found at: {base_path}")

    props_path = Path(base_path) / ".hoodie" / "hoodie.properties"
    properties: Dict[str, str] = {}
    for line in props_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        properties[k.strip()] = v.strip()

    partitions = sorted(
        p.name
        for p in Path(base_path).iterdir()
        if p.is_dir() and not p.name.startswith(".")
    )
    commits = list_commits(base_path)
    cleans = list_cleans(base_path)
    archived_dir = Path(base_path) / ".hoodie" / "archived"
    archived_count = len(list(archived_dir.glob("*"))) if archived_dir.is_dir() else 0

    return {
        "base_path": base_path,
        "table_name": properties.get("hoodie.table.name"),
        "table_type": properties.get("hoodie.table.type"),
        "base_file_format": properties.get("hoodie.table.base.file.format"),
        "record_key_fields": properties.get("hoodie.table.recordkey.fields"),
        "partition_fields": properties.get("hoodie.table.partition.fields"),
        "precombine_field": properties.get("hoodie.table.precombine.field"),
        "partitions": partitions,
        "commit_count": len(commits),
        "commits": commits,
        "clean_instants": cleans,
        "archived_files_count": archived_count,
        "parquet_file_count": count_parquet_files(base_path),
    }


def clean_old_versions(
    spark: SparkSession,
    base_path: str,
    hudi_options: Dict[str, str],
    commits_retained: int = 1,
) -> Dict[str, Any]:
    """Run Hudi Cleaner via Spark SQL procedure run_clean on a COPY_ON_WRITE table.

    Note: Compaction applies only to MERGE_ON_READ tables (delta logs). For COPY_ON_WRITE
    tables, Cleaning removes superseded Parquet file slices beyond commits_retained.
    """
    import uuid

    if not table_exists(base_path):
        raise FileNotFoundError(f"Hudi table not found at: {base_path}")
    if commits_retained < 1:
        raise ValueError("commits_retained must be >= 1.")

    parquet_before = count_parquet_files(base_path)
    cleans_before = list_cleans(base_path)

    # Register an external table reference in Spark's in-memory catalog (never dropped to avoid deleting data)
    catalog_table = f"hudi_clean_{uuid.uuid4().hex[:12]}"
    spark.sql(f"CREATE TABLE IF NOT EXISTS {catalog_table} USING hudi LOCATION '{base_path}'")

    # Execute Hudi's built-in Spark SQL cleaning procedure
    spark.sql(
        f"""
        CALL run_clean(
            table => '{catalog_table}',
            retain_commits => {int(commits_retained)},
            clean_policy => 'KEEP_LATEST_COMMITS'
        )
        """
    ).collect()

    parquet_after = count_parquet_files(base_path)
    cleans_after = list_cleans(base_path)

    return {
        "base_path": base_path,
        "commits_retained": commits_retained,
        "parquet_before": parquet_before,
        "parquet_after": parquet_after,
        "files_removed": max(0, parquet_before - parquet_after),
        "cleans_before": len(cleans_before),
        "cleans_after": len(cleans_after),
        "new_clean_instants": [c for c in cleans_after if c not in cleans_before],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Apache Hudi operational utilities.")
    parser.add_argument(
        "--layer",
        choices=["bronze", "silver", "gold"],
        default="bronze",
        help="Medallion layer to inspect or maintain.",
    )
    parser.add_argument(
        "--action",
        choices=["metadata", "commits", "time-travel", "incremental", "clean"],
        required=True,
        help="Operation to execute.",
    )
    parser.add_argument("--data-lake-root", default=None, help="Override data-lake root path.")
    parser.add_argument("--instant", default=None, help="Commit instant for time-travel or begin instant.")
    parser.add_argument("--end-instant", default=None, help="Optional end instant for incremental reads.")
    parser.add_argument(
        "--commits-retained",
        type=int,
        default=10,
        help="Number of recent commits to retain during clean.",
    )
    args = parser.parse_args()

    cfg = get_storage_config(args.data_lake_root)
    base_path = _resolve_base_path_for_layer(args.layer, cfg)

    if args.action == "commits":
        print(json.dumps(list_commits(base_path), indent=2))
        return

    if args.action == "metadata":
        print(json.dumps(get_table_metadata(base_path), indent=2))
        return

    spark = create_spark_session(f"hudi-ops-{args.action}", include_kafka=False)
    try:
        if args.action == "time-travel":
            if not args.instant:
                raise ValueError("--instant is required for time-travel.")
            df = read_time_travel(spark, base_path, args.instant)
            print(f"Row count as of {args.instant}: {df.count()}")
            df.show(20, truncate=False)
        elif args.action == "incremental":
            if not args.instant:
                raise ValueError("--instant is required for incremental.")
            df = read_incremental(spark, base_path, args.instant, args.end_instant)
            print(f"Incremental row count from {args.instant}: {df.count()}")
            df.show(20, truncate=False)
        elif args.action == "clean":
            opts = _resolve_options_for_layer(args.layer, cfg, operation="upsert")
            result = clean_old_versions(spark, base_path, opts, commits_retained=args.commits_retained)
            print(json.dumps(result, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
