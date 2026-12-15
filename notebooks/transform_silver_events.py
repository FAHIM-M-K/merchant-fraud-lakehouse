# Databricks notebook source
# MAGIC %md
# MAGIC # Transform Bronze events into typed Silver history
# MAGIC Run with a single writer. Each run reads completed Bronze releases and
# MAGIC records a Silver success only after all event and quarantine writes.
# MAGIC Cross-source reconciliation and current-state tables build on this history.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel

bronze = "payment_risk.fraud_bronze"
silver = "payment_risk.fraud_silver"
event_fields = (
    "event_id STRING, merchant_id STRING, event_at TIMESTAMP, "
    "available_at TIMESTAMP, amount_cents BIGINT, currency STRING"
)
# These contracts mirror the Parquet sources. Batch and source timing are
# carried through separately from the Bronze envelope.
contracts = {
    "payments": (
        "payment_events",
        (
            f"{event_fields}, payment_id STRING, payment_reference STRING, "
            "card_token STRING, customer_token STRING, device_token STRING, "
            "card_network STRING, card_type STRING, issuer_country STRING, ip_country STRING, "
            "channel STRING, authentication_status STRING, status STRING, decline_reason STRING"
        ),
        {"decline_reason"},
    ),
    "refunds": (
        "refund_events",
        (
            f"{event_fields}, refund_id STRING, payment_id STRING, refund_reason STRING, "
            "refund_type STRING"
        ),
        set(),
    ),
    "payouts": (
        "payout_events",
        (
            f"{event_fields}, payout_id STRING, account_id STRING, status STRING, "
            "scheduled_at TIMESTAMP, completed_at TIMESTAMP"
        ),
        {"completed_at"},
    ),
    "postgres_cdc": (
        "operational_changes",
        (
            "change_id BIGINT, source_table STRING, record_id STRING, operation STRING, "
            "before_json STRING, after_json STRING"
        ),
        {"before_json", "after_json"},
    ),
}
lineage_columns = {
    "dataset_id": "STRING",
    "stream": "STRING",
    "event_id": "STRING",
    "batch_date": "DATE",
    "source_at": "TIMESTAMP",
    "available_at": "TIMESTAMP",
    "captured_at": "TIMESTAMP",
    "source_file": "STRING",
    "ingest_run_id": "STRING",
    "release_id": "STRING",
}

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS payment_risk.fraud_silver.event_ingestion_runs (
# MAGIC     dataset_id STRING NOT NULL,
# MAGIC     release_id STRING NOT NULL,
# MAGIC     input_rows BIGINT NOT NULL,
# MAGIC     valid_rows BIGINT NOT NULL,
# MAGIC     quarantined_rows BIGINT NOT NULL,
# MAGIC     processed_at TIMESTAMP NOT NULL
# MAGIC ) USING DELTA;

# COMMAND ----------


def validate(stream, parsed, nullable):
    event = F.col("record")
    event_schema = parsed.schema["record"].dataType
    required_fields = [
        field.name for field in event_schema if field.name not in nullable
    ]
    missing = F.lit(False)
    for name in required_fields:
        field = event[name]
        missing = missing | field.isNull()
        if event_schema[name].dataType.simpleString() == "string":
            missing = missing | (F.length(F.trim(field)) == 0)

    reason = F.when(missing, "MISSING_OR_MALFORMED_FIELD")
    if stream == "postgres_cdc":
        operation = event["operation"]
        before = event["before_json"]
        after = event["after_json"]
        invalid_images = (
            ((operation == "INSERT") & (before.isNotNull() | after.isNull()))
            | ((operation == "UPDATE") & (before.isNull() | after.isNull()))
            | ((operation == "DELETE") & (before.isNull() | after.isNotNull()))
        )
        return (
            reason.when(
                event["change_id"].cast("string") != F.col("event_id"), "KEY_MISMATCH"
            )
            .when(
                ~event["source_table"].isin(
                    "merchants", "merchant_accounts", "disputes"
                ),
                "INVALID_CDC_TABLE",
            )
            .when(
                ~operation.isin("INSERT", "UPDATE", "DELETE") | invalid_images,
                "INVALID_CDC_CHANGE",
            )
        )

    reason = (
        reason.when(event["event_id"] != F.col("event_id"), "KEY_MISMATCH")
        .when(
            (event["event_at"] != F.col("source_at"))
            | (event["available_at"] != F.col("available_at")),
            "INVALID_EVENT_TIMING",
        )
        .when(
            (event["amount_cents"] <= 0) | (event["currency"] != "USD"),
            "INVALID_AMOUNT_OR_CURRENCY",
        )
    )
    if stream == "payments":
        status = event["status"]
        reason = reason.when(
            ~event["issuer_country"].rlike("^[A-Z]{2}$")
            | ~event["ip_country"].rlike("^[A-Z]{2}$")
            | ~event["card_type"].isin("credit", "debit", "prepaid"),
            "INVALID_CARD_OR_COUNTRY",
        )
        return reason.when(
            ~status.isin("captured", "declined")
            | ((status == "declined") != event["decline_reason"].isNotNull())
            | ~event["authentication_status"].isin("passed", "failed", "not_requested")
            | ((status == "captured") & (event["authentication_status"] == "failed")),
            "INVALID_PAYMENT_STATE",
        )
    if stream == "payouts":
        status = event["status"]
        return reason.when(
            ~status.isin("scheduled", "completed")
            | ((status == "completed") != event["completed_at"].isNotNull())
            | ((status == "completed") & (event["completed_at"] != event["event_at"]))
            | ((status == "scheduled") & (event["event_at"] > event["scheduled_at"])),
            "INVALID_PAYOUT_STATE",
        )
    return reason.when(event["refund_type"] != "full", "INVALID_REFUND_TYPE")


def create_event_tables():
    # Use the same column definitions for JSON parsing and Delta table creation.
    # SQL IF NOT EXISTS preserves any writes from a previous attempt.
    for table, schema, _ in contracts.values():
        payload_columns = dict(field.strip().split() for field in schema.split(","))
        columns = lineage_columns | {
            name: data_type
            for name, data_type in payload_columns.items()
            if name not in lineage_columns
        }
        create_event_table(table, columns)
    create_event_table(
        "event_quarantine",
        lineage_columns | {"quarantine_reason": "STRING", "payload": "STRING"},
    )


def create_event_table(table, columns):
    definition = ", ".join(f"{name} {data_type}" for name, data_type in columns.items())
    spark.sql(f"CREATE TABLE IF NOT EXISTS {silver}.{table} ({definition}) USING DELTA")


def merge_events(table, rows):
    rows.createOrReplaceTempView("silver_event_batch")
    spark.sql(f"""
        MERGE INTO {table} AS target
        USING silver_event_batch AS source
        ON target.dataset_id = source.dataset_id
           AND target.stream = source.stream
           AND target.event_id = source.event_id
        WHEN NOT MATCHED THEN INSERT *
    """)


def transform_stream(batch, stream, table, schema, nullable):
    parsed = batch.where(F.col("stream") == stream).withColumn(
        "record", F.from_json("payload", schema, {"timeZone": "UTC"})
    )
    # Normalize controlled codes only. Never rewrite identifiers or tokens.
    record = F.col("record")
    for name in ("currency", "issuer_country", "ip_country"):
        if name in parsed.schema["record"].dataType.names:
            record = record.withField(name, F.upper(F.trim(F.col(f"record.{name}"))))
    parsed = parsed.withColumn("record", record)
    classified = parsed.withColumn(
        "quarantine_reason", validate(stream, parsed, nullable)
    ).persist(StorageLevel.DISK_ONLY)

    dimensions = tuple(lineage_columns)
    try:
        counts = {
            row["quarantined"]: row["count"]
            for row in classified.groupBy(
                F.col("quarantine_reason").isNotNull().alias("quarantined")
            )
            .count()
            .collect()
        }
        typed_fields = [
            F.col(f"record.{field.name}").alias(field.name)
            for field in parsed.schema["record"].dataType
            if field.name not in dimensions
        ]
        valid = classified.where(F.col("quarantine_reason").isNull())
        quarantined = classified.where(F.col("quarantine_reason").isNotNull())
        merge_events(f"{silver}.{table}", valid.select(*dimensions, *typed_fields))
        merge_events(
            f"{silver}.event_quarantine",
            quarantined.select(*dimensions, "quarantine_reason", "payload"),
        )
        return counts.get(False, 0), counts.get(True, 0)
    finally:
        classified.unpersist()


# COMMAND ----------


def transform_release(release):
    batch = (
        spark.table(f"{bronze}.raw_events")
        .where(
            (F.col("dataset_id") == release.dataset_id)
            & F.col("batch_date").between(release.first_date, release.last_date)
        )
        .withColumn("release_id", F.lit(release.release_id))
    )

    # A Bronze retry may have written events before logging success. Select
    # by the committed date range so those earlier writes are included.
    input_rows = batch.count()
    if not release.inserted_rows <= input_rows <= release.input_rows or (
        input_rows == 0 and release.input_rows > 0
    ):
        raise ValueError(
            f"Unexpected Bronze count for {release.dataset_id}/{release.release_id}"
        )
    valid_rows = quarantined_rows = 0
    for stream, (table, schema, nullable) in contracts.items():
        valid, quarantined = transform_stream(batch, stream, table, schema, nullable)
        valid_rows += valid
        quarantined_rows += quarantined

    if input_rows != valid_rows + quarantined_rows:
        raise ValueError(
            f"Unexpected stream or count mismatch in {release.dataset_id}/{release.release_id}"
        )
    # Count persisted rows, including writes from a previous interrupted attempt.
    destinations = [table for table, _, _ in contracts.values()] + ["event_quarantine"]
    totals = spark.sql(
        " UNION ALL ".join(
            f"SELECT '{table}' AS destination, count(*) AS n FROM {silver}.{table} "
            "WHERE dataset_id = :dataset AND release_id = :release"
            for table in destinations
        ),
        args={"dataset": release.dataset_id, "release": release.release_id},
    ).collect()
    written = {row.destination: row.n for row in totals}
    if (
        written.pop("event_quarantine") != quarantined_rows
        or sum(written.values()) != valid_rows
    ):
        raise ValueError(f"Silver write counts disagree for {release.release_id}")
    spark.sql(
        f"""
        INSERT INTO {silver}.event_ingestion_runs
        VALUES (:dataset, :release, :input, :valid, :quarantined, current_timestamp())
        """,
        args={
            "dataset": release.dataset_id,
            "release": release.release_id,
            "input": input_rows,
            "valid": valid_rows,
            "quarantined": quarantined_rows,
        },
    )
    print(
        f"{release.dataset_id}/{release.release_id}: "
        f"{input_rows:,} read, {valid_rows:,} valid, {quarantined_rows:,} quarantined"
    )


def transform_available():
    completed = spark.table(f"{silver}.event_ingestion_runs").select(
        "dataset_id", "release_id"
    )
    releases = (
        spark.table(f"{bronze}.ingestion_runs")
        .where(F.col("status") == "SUCCESS")
        .join(completed, ["dataset_id", "release_id"], "left_anti")
        .select(
            "dataset_id",
            "release_id",
            "first_date",
            "last_date",
            "input_rows",
            "inserted_rows",
        )
        .orderBy("dataset_id", "first_date")
        .collect()
    )
    if not releases:
        print("No new Bronze releases for Silver.")
    for release in releases:
        transform_release(release)


create_event_tables()
transform_available()
