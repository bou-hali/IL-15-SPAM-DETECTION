"""Individual diagnostic and functional tests for scripts/hudi_operations.py."""

from __future__ import annotations

import pytest

from configs.spark_config import create_spark_session
from configs.storage_config import (
    BRONZE_MESSAGE_JSON_SCHEMA,
    get_bronze_hudi_options,
    get_storage_config,
)
from scripts.hudi_operations import (
    clean_old_versions,
    get_table_metadata,
    insert_records,
    list_commits,
    read_hudi_table,
    read_incremental,
    read_time_travel,
    table_exists,
    upsert_records,
)


def _sample_df(spark, rows):
    return spark.createDataFrame(rows, schema=BRONZE_MESSAGE_JSON_SCHEMA)


def test_insert_creates_table_and_partitions(spark, tmp_path):
    """Test 1 (INSERT): isolated path, initial commit, Parquet + source partitions."""
    cfg = get_storage_config(str(tmp_path))
    assert str(tmp_path) in cfg.bronze_base_path
    opts = get_bronze_hudi_options(cfg, operation="insert")

    df = _sample_df(
        spark,
        [
            ("m1", "sms_spam_collection", "+331", None, None, "hello", "ham", None, "2026-12-01T10:00:00Z"),
            ("m2", "enron_email_dataset", "a@enron.com", "b@enron.com", "Q4", "report", None, "2001-10-16T14:32:00Z", "2026-12-01T10:00:05Z"),
        ],
    )
    insert_records(df, cfg.bronze_base_path, opts, mode="overwrite")

    assert table_exists(cfg.bronze_base_path)
    res = read_hudi_table(spark, cfg.bronze_base_path)
    assert res.count() == 2
    meta = get_table_metadata(cfg.bronze_base_path)
    assert meta["partitions"] == ["source=enron_email_dataset", "source=sms_spam_collection"]


def test_upsert_and_precombine_recent_then_older(spark, tmp_path):
    """Test 2 (UPSERT + DefaultHoodieRecordPayload): recent write then older write preserves recent."""
    cfg = get_storage_config(str(tmp_path))
    opts = get_bronze_hudi_options(cfg, operation="upsert")

    assert opts["hoodie.datasource.write.payload.class"] == "org.apache.hudi.common.model.DefaultHoodieRecordPayload"
    assert opts["hoodie.payload.ordering.field"] == "ingestion_time"
    assert opts["hoodie.datasource.write.precombine.field"] == "ingestion_time"

    # Commit 1: recent ingestion_time = 10:00:01Z
    df_recent = _sample_df(
        spark,
        [("m-pre", "enron_email_dataset", "a@enron.com", "b@enron.com", "sub", "recent email", None, None, "2026-12-01T10:00:01Z")],
    )
    insert_records(df_recent, cfg.bronze_base_path, opts, mode="overwrite")

    # Commit 2: older ingestion_time = 09:00:00Z -> must NOT overwrite recent email
    df_older = _sample_df(
        spark,
        [("m-pre", "enron_email_dataset", "a@enron.com", "b@enron.com", "sub", "stale older email", None, None, "2026-12-01T09:00:00Z")],
    )
    upsert_records(df_older, cfg.bronze_base_path, opts)

    row_after_older = read_hudi_table(spark, cfg.bronze_base_path).collect()[0]
    assert row_after_older["text"] == "recent email"
    assert row_after_older["ingestion_time"] == "2026-12-01T10:00:01Z"

    # Commit 3: newer ingestion_time = 11:00:00Z -> MUST update record
    df_newer = _sample_df(
        spark,
        [("m-pre", "enron_email_dataset", "a@enron.com", "b@enron.com", "sub", "newer email", None, None, "2026-12-01T11:00:00Z")],
    )
    upsert_records(df_newer, cfg.bronze_base_path, opts)

    row_after_newer = read_hudi_table(spark, cfg.bronze_base_path).collect()[0]
    assert row_after_newer["text"] == "newer email"
    assert row_after_newer["ingestion_time"] == "2026-12-01T11:00:00Z"


def test_time_travel_reads_previous_commit(spark, tmp_path):
    """Test 3 (Time Travel): read exact historical snapshot as of commit 1."""
    cfg = get_storage_config(str(tmp_path))
    opts = get_bronze_hudi_options(cfg, operation="upsert")

    insert_records(
        _sample_df(spark, [("m1", "sms_spam_collection", "+331", None, None, "v1 text", "ham", None, "2026-12-01T10:00:00Z")]),
        cfg.bronze_base_path,
        opts,
        mode="overwrite",
    )
    upsert_records(
        _sample_df(spark, [("m1", "sms_spam_collection", "+331", None, None, "v2 text", "spam", None, "2026-12-01T10:05:00Z")]),
        cfg.bronze_base_path,
        opts,
    )

    commits = list_commits(cfg.bronze_base_path)
    assert len(commits) == 2

    snap_c1 = read_time_travel(spark, cfg.bronze_base_path, commits[0]["instant"]).collect()
    assert len(snap_c1) == 1
    assert snap_c1[0]["text"] == "v1 text"
    assert snap_c1[0]["label"] == "ham"


def test_incremental_read_returns_only_changes_after_instant(spark, tmp_path):
    """Test 4 (Incremental): read only records committed after commit 1."""
    cfg = get_storage_config(str(tmp_path))
    opts = get_bronze_hudi_options(cfg, operation="upsert")

    insert_records(
        _sample_df(spark, [("m1", "sms_spam_collection", "+331", None, None, "c1", "ham", None, "2026-12-01T10:00:00Z")]),
        cfg.bronze_base_path,
        opts,
        mode="overwrite",
    )
    upsert_records(
        _sample_df(spark, [("m2", "sms_spam_collection", "+332", None, None, "c2", "spam", None, "2026-12-01T10:05:00Z")]),
        cfg.bronze_base_path,
        opts,
    )

    commits = list_commits(cfg.bronze_base_path)
    inc_ids = [r["message_id"] for r in read_incremental(spark, cfg.bronze_base_path, commits[0]["instant"]).collect()]
    assert inc_ids == ["m2"]


def test_metadata_inspection(spark, tmp_path):
    """Test 5 (Metadata): inspect hoodie.properties, table type, format, keys, commits."""
    cfg = get_storage_config(str(tmp_path))
    opts = get_bronze_hudi_options(cfg, operation="insert")

    insert_records(
        _sample_df(spark, [("m1", "sms_spam_collection", "+331", None, None, "meta", "ham", None, "2026-12-01T10:00:00Z")]),
        cfg.bronze_base_path,
        opts,
        mode="overwrite",
    )

    meta = get_table_metadata(cfg.bronze_base_path)
    assert meta["table_name"] == "bronze_messages"
    assert meta["table_type"] == "COPY_ON_WRITE"
    assert meta["base_file_format"] == "PARQUET"
    assert meta["record_key_fields"] == "message_id"
    assert meta["partition_fields"] == "source"
    assert meta["precombine_field"] == "ingestion_time"
    assert meta["commit_count"] == 1
    assert meta["parquet_file_count"] >= 1


def test_clean_old_versions_removes_superseded_parquet_files(spark, tmp_path):
    """Test 6 (Clean): run_clean removes obsolete Parquet slices beyond commits_retained=1."""
    cfg = get_storage_config(str(tmp_path))
    opts = get_bronze_hudi_options(cfg, operation="upsert")

    for i, ts in enumerate(["2026-12-01T10:00:00Z", "2026-12-01T10:05:00Z", "2026-12-01T10:10:00Z"], start=1):
        df = _sample_df(spark, [("m1", "sms_spam_collection", "+331", None, None, f"version {i}", "ham", None, ts)])
        if i == 1:
            insert_records(df, cfg.bronze_base_path, opts, mode="overwrite")
        else:
            upsert_records(df, cfg.bronze_base_path, opts)

    clean_res = clean_old_versions(spark, cfg.bronze_base_path, opts, commits_retained=1)
    assert clean_res["cleans_after"] >= 1
    assert clean_res["files_removed"] >= 1
    assert clean_res["parquet_after"] < clean_res["parquet_before"]

    # Table remains readable and keeps latest version
    latest = read_hudi_table(spark, cfg.bronze_base_path).collect()
    assert len(latest) == 1
    assert latest[0]["text"] == "version 3"
