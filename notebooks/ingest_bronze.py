# Databricks notebook source
# MAGIC %md
# MAGIC # Ingest a Bronze release
# MAGIC
# MAGIC Run one release at a time. Set the release to the dataset ID and date-range
# MAGIC directory printed by the publisher. A release is ready when its manifest is present.
# MAGIC The first run loads the historical range. The next run takes one new date.

# COMMAND ----------

import hashlib
import json
import re
import time
from datetime import UTC, date, datetime, timedelta
from uuid import uuid4

from pyspark.sql import functions as F

dbutils.widgets.text(
    "release", "merchant_full_42/2025-01-01_2025-12-30", "Published release"
)

# COMMAND ----------

release_path = dbutils.widgets.get("release").strip()
if not re.fullmatch(
    r"[a-z][a-z0-9_]{2,35}/\d{4}-\d{2}-\d{2}_\d{4}-\d{2}-\d{2}", release_path
):
    raise ValueError("Enter the published release as dataset_id/first_date_last_date.")

volume_root = "/Volumes/payment_risk/fraud_bronze/landing/"
release_root = volume_root + release_path
manifest_text = dbutils.fs.head(f"{release_root}/manifest.json", 1_000_000)
manifest = json.loads(manifest_text)
manifest_hash = hashlib.sha256(manifest_text.encode("utf-8")).hexdigest()
dataset_id, release_id = release_path.split("/")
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

streams = ("payments", "refunds", "payouts", "postgres_cdc")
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
run_id = uuid4().hex
started_at = datetime.now(UTC)
timer = time.monotonic()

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
completed = spark.table(runs_table).where(
    (F.col("dataset_id") == dataset_id) & (F.col("status") == "SUCCESS")
)
prior_release = completed.where(F.col("release_id") == release_id).first()
if prior_release:
    if prior_release["manifest_sha256"] != manifest_hash:
        raise ValueError(
            "A different manifest has already been ingested for this release ID."
        )
else:
    previous = completed.orderBy(F.desc("last_date")).first()
    next_date = previous["last_date"] + timedelta(days=1) if previous else dataset_start
    expected_watermark = previous["last_change_id"] if previous else 0
    if (first, previous_change_id) != (next_date, expected_watermark):
        raise ValueError(
            f"Expected next release to start {next_date} after CDC ID {expected_watermark}."
        )

incoming = None
for stream in streams:
    source = spark.read.parquet(f"{release_root}/payload/{stream}.parquet")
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

change_id = F.when(F.col("stream") == "postgres_cdc", F.col("event_id")).cast("long")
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

# Collapse identical deliveries and reject differing payloads for a new event key.
keys = ["dataset_id", "stream", "event_id"]
event_fields = [name for name in incoming.columns if name not in keys]
grouped = incoming.groupBy(*keys).agg(
    F.min(F.struct(*event_fields)).alias("record"),
    F.max("payload").alias("largest_payload"),
)
grouped.select(
    *keys,
    *(
        F.when(
            F.col("record.payload") != F.col("largest_payload"),
            F.raise_error(F.lit("Conflicting payloads for the same source event ID")),
        )
        .otherwise(F.col("record.payload"))
        .alias("payload")
        if field == "payload"
        else F.col(f"record.{field}").alias(field)
        for field in event_fields
    ),
).createOrReplaceTempView("bronze_release_events")

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO payment_risk.fraud_bronze.raw_events AS target
# MAGIC USING bronze_release_events AS source
# MAGIC ON target.dataset_id = source.dataset_id
# MAGIC    AND target.stream = source.stream
# MAGIC    AND target.event_id = source.event_id
# MAGIC WHEN NOT MATCHED THEN INSERT *;

# COMMAND ----------

# Count rows tagged by this run. A retry after MERGE but before this append
# matches the same source keys and records zero additional inserts.
input_rows = sum(expected_counts.values())
inserted_rows = spark.table(raw_table).where(F.col("ingest_run_id") == run_id).count()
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
