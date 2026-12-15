# Databricks notebook source
# MAGIC %md
# MAGIC # Ingest published Bronze releases
# MAGIC Run all cells with a single writer. Each invocation drains ready releases in
# MAGIC date order and exits. The publisher writes manifest.json last and never
# MAGIC replaces a published release. The Delta success log survives job restarts.

# COMMAND ----------

import hashlib
import json
import re
import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from uuid import uuid4

from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS payment_risk.fraud_bronze.raw_events (
# MAGIC     dataset_id STRING NOT NULL,
# MAGIC     stream STRING NOT NULL,
# MAGIC     event_id STRING NOT NULL,
# MAGIC     batch_date DATE NOT NULL,
# MAGIC     source_at TIMESTAMP NOT NULL,
# MAGIC     available_at TIMESTAMP NOT NULL,
# MAGIC     captured_at TIMESTAMP,
# MAGIC     source_file STRING NOT NULL,
# MAGIC     payload STRING NOT NULL,
# MAGIC     ingest_run_id STRING NOT NULL,
# MAGIC     ingested_at TIMESTAMP NOT NULL
# MAGIC ) USING DELTA
# MAGIC COMMENT 'Append-only payment and PostgreSQL change events with original source timing';

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS payment_risk.fraud_bronze.ingestion_runs (
# MAGIC     run_id STRING NOT NULL,
# MAGIC     dataset_id STRING NOT NULL,
# MAGIC     release_id STRING NOT NULL,
# MAGIC     manifest_sha256 STRING NOT NULL,
# MAGIC     first_date DATE NOT NULL,
# MAGIC     last_date DATE NOT NULL,
# MAGIC     last_change_id BIGINT NOT NULL,
# MAGIC     input_rows BIGINT NOT NULL,
# MAGIC     inserted_rows BIGINT NOT NULL,
# MAGIC     duplicate_rows BIGINT NOT NULL,
# MAGIC     started_at TIMESTAMP NOT NULL,
# MAGIC     duration_ms BIGINT NOT NULL,
# MAGIC     status STRING NOT NULL
# MAGIC ) USING DELTA
# MAGIC COMMENT 'Successful Bronze release runs and the committed CDC watermark';

# COMMAND ----------

runs_table = "payment_risk.fraud_bronze.ingestion_runs"
raw_table = "payment_risk.fraud_bronze.raw_events"
landing = Path("/Volumes/payment_risk/fraud_bronze/landing")
streams = ("payments", "refunds", "payouts", "postgres_cdc")

# COMMAND ----------


def pending_releases(root, completed):
    # List directory names only for completed releases. Never scan historical payloads.
    for dataset in sorted(root.iterdir()):
        if (
            not re.fullmatch(r"[a-z][a-z0-9_]{2,35}", dataset.name)
            or not dataset.is_dir()
        ):
            continue
        for folder in sorted(dataset.iterdir()):
            if not re.fullmatch(r"\d{4}-\d{2}-\d{2}_\d{4}-\d{2}-\d{2}", folder.name):
                continue
            if (dataset.name, folder.name) in completed:
                continue
            if (folder / "manifest.json").is_file():
                yield folder
            else:
                print(f"Waiting for manifest: {dataset.name}/{folder.name}")


def read_manifest(folder, previous):
    dataset_id, release_id = folder.parent.name, folder.name
    content = (folder / "manifest.json").read_bytes()
    manifest = json.loads(content)
    first, last = map(date.fromisoformat, release_id.split("_"))
    dataset_start = date.fromisoformat(manifest["dataset_start"])
    if (
        manifest["format_version"] != 1
        or manifest["dataset_id"] != dataset_id
        or manifest["release_id"] != release_id
        or manifest["first_date"] != first.isoformat()
        or manifest["last_date"] != last.isoformat()
        or not dataset_start <= first <= last
    ):
        raise ValueError("Manifest identity or date range does not match the release.")

    days = [first + timedelta(days=offset) for offset in range((last - first).days + 1)]
    if [record["date"] for record in manifest["days"]] != [
        day.isoformat() for day in days
    ] or set(manifest["files"]) != {f"{stream}.parquet" for stream in streams}:
        raise ValueError("Manifest is missing dates or payload files.")

    expected_counts = {}
    for record in manifest["days"]:
        counts = record["row_counts"]
        if set(counts) != set(streams) or any(
            type(n) is not int or n < 0 for n in counts.values()
        ):
            raise ValueError(f"Invalid stream counts on {record['date']}.")
        expected_counts.update(
            {
                (stream, date.fromisoformat(record["date"])): count
                for stream, count in counts.items()
            }
        )

    previous_change_id = manifest["previous_change_id"]
    last_change_id = manifest["last_change_id"]
    if not 0 <= previous_change_id <= last_change_id:
        raise ValueError("Invalid CDC watermark interval.")

    next_date, watermark = previous or (dataset_start, 0)
    if (first, previous_change_id) != (next_date, watermark):
        raise ValueError(
            f"{dataset_id}/{release_id}: expected start {next_date} after CDC ID "
            f"{watermark}, received {first} after {previous_change_id}."
        )
    return manifest, hashlib.sha256(content).hexdigest(), expected_counts


# COMMAND ----------


def read_events(folder, run_id, started_at):
    dataset_id = folder.parent.name
    incoming = None
    for stream in streams:
        source = spark.read.parquet(f"{folder}/payload/{stream}.parquet")
        cdc = stream == "postgres_cdc"
        event_id = F.col("change_id").cast("string") if cdc else F.col("event_id")
        source_at = F.col("source_at" if cdc else "event_at")
        captured_at = F.col("captured_at") if cdc else F.lit(None).cast("timestamp")
        rows = source.select(
            F.lit(dataset_id).alias("dataset_id"),
            F.lit(stream).alias("stream"),
            event_id.alias("event_id"),
            F.col("batch_date"),
            source_at.alias("source_at"),
            F.col("available_at"),
            captured_at.alias("captured_at"),
            F.col("_metadata.file_path").alias("source_file"),
            F.to_json(
                F.struct(*(F.col(name) for name in source.columns)),
                {"timeZone": "UTC", "ignoreNullFields": "false"},
            ).alias("payload"),
            F.lit(run_id).alias("ingest_run_id"),
            F.lit(started_at).alias("ingested_at"),
        )
        incoming = rows if incoming is None else incoming.unionByName(rows)

    return incoming


# COMMAND ----------


def validate_events(incoming, manifest, expected_counts):
    previous_change_id = manifest["previous_change_id"]
    last_change_id = manifest["last_change_id"]
    change_id = F.when(F.col("stream") == "postgres_cdc", F.col("event_id")).cast(
        "long"
    )
    invalid = (
        F.col("event_id").isNull()
        | (F.length("event_id") == 0)
        | F.col("source_at").isNull()
        | F.col("available_at").isNull()
        | (F.col("available_at") < F.col("source_at"))
        | (
            (F.col("stream") == "postgres_cdc")
            & (
                change_id.isNull()
                | (change_id <= previous_change_id)
                | (change_id > last_change_id)
            )
        )
    )
    counts = incoming.groupBy("stream", "batch_date").agg(
        F.count("*").alias("row_count"),
        F.sum(F.when(invalid, 1).otherwise(0)).alias("invalid_rows"),
        F.max(change_id).alias("largest_change_id"),
    )
    actual_counts = {}
    seen_change_id = previous_change_id
    for row in counts.collect():
        key = (row["stream"], row["batch_date"])
        if key not in expected_counts or row["invalid_rows"]:
            raise ValueError(f"Unexpected batch or invalid event envelope: {key}")
        actual_counts[key] = row["row_count"]
        if row["largest_change_id"] is not None:
            seen_change_id = max(seen_change_id, row["largest_change_id"])
    if actual_counts != {key: count for key, count in expected_counts.items() if count}:
        raise ValueError("Payload row counts do not match the published manifest.")
    if seen_change_id != last_change_id:
        raise ValueError("Payload does not reach the advertised CDC watermark.")


# COMMAND ----------


def merge_events(incoming):
    # Deduplicate before MERGE. Two different payloads for one key are ambiguous.
    keys = ["dataset_id", "stream", "event_id"]
    grouped = incoming.groupBy(*keys).agg(
        F.first(F.struct(*incoming.columns)).alias("event"),
        F.min("payload").alias("min_payload"),
        F.max("payload").alias("max_payload"),
    )
    unique_events = (
        grouped.select("event.*", "min_payload", "max_payload")
        .withColumn(
            "payload",
            F.when(
                F.col("min_payload") != F.col("max_payload"),
                F.raise_error(
                    F.lit("Conflicting payloads for the same source event ID")
                ),
            ).otherwise(F.col("payload")),
        )
        .drop("min_payload", "max_payload")
    )
    unique_events.createOrReplaceTempView("bronze_release_events")
    spark.sql("""
        MERGE INTO payment_risk.fraud_bronze.raw_events AS target
        USING bronze_release_events AS source
        ON target.dataset_id = source.dataset_id
           AND target.stream = source.stream
           AND target.event_id = source.event_id
        WHEN NOT MATCHED THEN INSERT *
    """)


# COMMAND ----------


def ingest_release(folder, previous):
    run_id = uuid4().hex
    started_at = datetime.now(UTC)
    timer = time.monotonic()
    manifest, manifest_hash, expected_counts = read_manifest(folder, previous)
    dataset_id, release_id = manifest["dataset_id"], manifest["release_id"]
    first, last = map(date.fromisoformat, release_id.split("_"))
    last_change_id = manifest["last_change_id"]
    print(f"Processing {dataset_id}/{release_id}")
    incoming = read_events(folder, run_id, started_at)
    validate_events(incoming, manifest, expected_counts)
    merge_events(incoming)

    # Count rows tagged by this run. A retry after MERGE but before this append
    # matches the same source keys and records zero additional inserts.
    input_rows = sum(expected_counts.values())
    inserted_rows = (
        spark.table(raw_table).where(F.col("ingest_run_id") == run_id).count()
    )
    duration_ms = round((time.monotonic() - timer) * 1000)
    result = {
        "run_id": run_id,
        "dataset_id": dataset_id,
        "release_id": release_id,
        "manifest_sha256": manifest_hash,
        "first_date": first,
        "last_date": last,
        "last_change_id": last_change_id,
        "input_rows": input_rows,
        "inserted_rows": inserted_rows,
        "duplicate_rows": input_rows - inserted_rows,
        "started_at": started_at,
        "duration_ms": duration_ms,
        "status": "SUCCESS",
    }
    spark.createDataFrame([result], schema=spark.table(runs_table).schema).write.mode(
        "append"
    ).saveAsTable(runs_table)
    print(
        f"{release_id}: received {input_rows:,}, inserted {inserted_rows:,}, "
        f"duplicates {input_rows - inserted_rows:,}, CDC watermark {last_change_id}"
    )
    return last + timedelta(days=1), last_change_id


# COMMAND ----------


def ingest_available():
    # Only small checkpoint records reach Python. Event rows stay in Spark.
    history = (
        spark.table(runs_table)
        .where(F.col("status") == "SUCCESS")
        .select("dataset_id", "release_id", "last_date", "last_change_id")
        .orderBy("last_date")
        .collect()
    )
    completed = {(row.dataset_id, row.release_id) for row in history}
    checkpoints = {
        row.dataset_id: (row.last_date + timedelta(days=1), row.last_change_id)
        for row in history
    }
    processed = 0
    for folder in pending_releases(landing, completed):
        dataset_id = folder.parent.name
        checkpoints[dataset_id] = ingest_release(folder, checkpoints.get(dataset_id))
        processed += 1
    print(f"Processed {processed} release(s)." if processed else "No new releases.")


ingest_available()
