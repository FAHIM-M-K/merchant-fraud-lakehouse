# Databricks notebook source
# MAGIC %md
# MAGIC # Score the merchant review queue
# MAGIC Replay reproduces the model run on its pinned historical features.
# MAGIC Daily mode scores one completed cutoff and keeps review history in Delta.
# MAGIC Use one job writer. The model includes the preprocessing used in training.
# MAGIC Run All replays the pinned demo model by default.
# MAGIC Daily jobs must pass an explicit model_uri task parameter.

# COMMAND ----------

REPLAY_MODEL_URI = "models:/m-58e98abb264749b09e9f2e2f199fc5f9"
dbutils.widgets.dropdown("mode", "replay", ["replay", "daily"])
dbutils.widgets.text("dataset_id", "merchant_full_42")
dbutils.widgets.text("model_uri", "")
dbutils.widgets.text("score_date", "")

# COMMAND ----------

from datetime import date, timedelta

import mlflow
import mlflow.sklearn
import numpy as np
import pandas as pd
from pyspark.sql import functions as F

GOLD = "payment_risk.fraud_gold"
KEY = ["dataset_id", "merchant_id", "score_date"]
spark.sql("SET TIME ZONE 'UTC'")


def resolve_model_uri(value, mode):
    uri = value.strip().strip("`").strip()
    if not uri:
        if mode == "replay":
            return REPLAY_MODEL_URI
        raise ValueError("Set model_uri to the approved model for daily scoring.")
    # Accept a model ID copied from MLflow or a URI copied from escaped Markdown.
    uri = uri.replace(r"models\:/", "models:/", 1)
    if uri.startswith("m-"):
        uri = f"models:/{uri}"
    if not uri.startswith("models:/m-") or not uri.removeprefix("models:/m-"):
        raise ValueError(
            "Enter a logged MLflow model ID. In replay mode, leave it blank to use the demo model."
        )
    return uri


mode = dbutils.widgets.get("mode")
dataset_id = dbutils.widgets.get("dataset_id").strip()
model_uri = resolve_model_uri(dbutils.widgets.get("model_uri"), mode)
requested_date = dbutils.widgets.get("score_date").strip()
if not dataset_id:
    raise ValueError(
        "Set dataset_id in the notebook widget or Lakeflow task parameters."
    )
if mode == "replay" and requested_date:
    raise ValueError(
        "Leave score_date blank to reproduce the model's full held-out replay."
    )

model_info = mlflow.models.get_model_info(model_uri)
run_id = (
    model_info.run_id
    or mlflow.get_logged_model(model_uri.removeprefix("models:/")).source_run_id
)
if not run_id:
    raise ValueError("The logged model must have a source comparison run.")
run = mlflow.get_run(run_id)
params = run.data.params
policy = run.data.tags["selected_policy"]
if params["dataset_id"] != dataset_id:
    raise ValueError("The requested dataset differs from the model's comparison run.")
limit = int(params["review_limit"])
cooldown = int(params["cooldown_days"])
if policy == "rules" or limit <= 0 or cooldown < 0:
    raise ValueError("Expected a trained model with a valid review policy.")

# COMMAND ----------


def latest_snapshot(table):
    name = f"{GOLD}.{table}"
    return int(spark.sql(f"DESCRIBE HISTORY {name} LIMIT 1").first()["version"])


def at_version(table, version):
    return spark.sql(f"SELECT * FROM {GOLD}.{table} VERSION AS OF {int(version)}")


def as_date(value):
    return pd.Timestamp(value).date()


def rank_queue(ordered_rows, last_review, limit, cooldown):
    day_rank = 0
    previous_day = None
    for day, merchant in ordered_rows:
        if day != previous_day:
            day_rank = 0
            previous_day = day
        previous_review = last_review.get(merchant)
        if previous_review is not None and (day - previous_review).days <= cooldown:
            yield None, False, True
            continue
        day_rank += 1
        selected = day_rank <= limit
        if selected:
            last_review[merchant] = day
        yield day_rank, selected, False


def read_replay_features():
    version = int(params["features_delta_version"])
    targets = (
        at_version("merchant_fraud_labels", params["labels_delta_version"])
        .where(
            (F.col("dataset_id") == dataset_id)
            & (F.col("label_version") == params["label_version"])
            & (F.col("evaluation_period") == "test")
            & (F.col("label_status") == "MATURE")
        )
        .select(*KEY, "fraud_label")
    )
    return (
        version,
        at_version("merchant_risk_features", version).join(
            targets.select(*KEY), KEY, "left_semi"
        ),
        targets,
    )


def daily_inputs(table):
    coverage = (
        spark.table(f"{GOLD}.committed_dates")
        .where(F.col("dataset_id") == dataset_id)
        .select("last_date")
        .first()
    )
    if coverage is None:
        raise ValueError("There is no committed data for this dataset.")
    day = date.fromisoformat(requested_date) if requested_date else coverage.last_date
    if day > coverage.last_date:
        raise ValueError("The requested cutoff has no committed data yet.")
    history = spark.table(table).where(F.col("dataset_id") == dataset_id)
    latest = history.agg(F.max("score_date")).first()[0]
    if latest is not None and day < latest:
        raise ValueError(
            "Daily review history is chronological. Use replay for historical scoring."
        )
    if latest == day:
        print(f"Daily queue already written for {dataset_id} on {day}.")
        return None
    previous = (
        history.where(
            F.col("selected")
            & F.col("score_date").between(day - timedelta(days=cooldown), day)
        )
        .groupBy("merchant_id")
        .agg(F.max("score_date").alias("last_review"))
    )
    version = latest_snapshot("merchant_risk_features")
    source = at_version("merchant_risk_features", version).where(
        (F.col("dataset_id") == dataset_id) & (F.col("score_date") == day)
    )
    return (
        version,
        source,
        {r.merchant_id: r.last_review for r in previous.collect()},
        day,
    )


def verify_replay(frame, targets):
    selected = frame.loc[frame["selected"], KEY].merge(
        targets.toPandas(), on=KEY, how="left", validate="one_to_one"
    )
    if selected["fraud_label"].isna().any():
        raise ValueError(
            "Replay selected a merchant-day outside the mature test cohort."
        )
    evidence = (
        at_version("fraud_label_disputes", params["evidence_delta_version"])
        .where(F.col("dataset_id") == dataset_id)
        .join(
            spark.createDataFrame(
                [
                    (r.dataset_id, r.merchant_id, as_date(r.score_date))
                    for r in selected.itertuples()
                ],
                "dataset_id string, merchant_id string, score_date date",
            ),
            KEY,
            "left_semi",
        )
    )
    covered = (
        evidence.select("dataset_id", "dispute_id", "amount_cents")
        .distinct()
        .agg(F.coalesce(F.sum("amount_cents"), F.lit(0)))
        .first()[0]
    )
    actual = {
        "reviews": len(selected),
        "positive_reviews": int(selected["fraud_label"].sum()),
        "covered_principal_cents": int(covered),
    }
    for metric, value in actual.items():
        expected = run.data.metrics[f"test_{policy}_{metric}"]
        if value != expected:
            raise ValueError(f"Replay {metric}: expected {expected}, got {value}.")
    print(f"Held-out replay matched the training run: {actual}")


def score_candidates(source, last_review):
    signature = model_info.signature
    if signature is None or signature.inputs is None:
        raise ValueError("Scoring requires the model's saved input signature.")
    columns = signature.inputs.inputs
    feature_names = [column.name for column in columns]
    candidates = (
        source.select(
            *KEY,
            "cutoff_at",
            "next_payout_cents",
            *(name for name in feature_names if name != "next_payout_cents"),
        )
        .limit(100_001)
        .toPandas()
    )
    if len(candidates) > 100_000 or candidates.duplicated(KEY).any():
        raise ValueError("Expected at most 100,000 unique merchant-day scoring rows.")
    if candidates.empty:
        return candidates

    inputs = candidates[feature_names].copy()
    for column in columns:
        name = column.name
        if column.type.name == "string":
            inputs[name] = (
                inputs[name].astype(object).where(inputs[name].notna(), np.nan)
            )
        elif column.type.name == "double":
            inputs[name] = pd.to_numeric(inputs[name], errors="raise").astype("float64")
        else:
            raise ValueError(f"Unsupported model input type for {name}: {column.type}.")

    model = mlflow.sklearn.load_model(model_uri)
    if list(model.classes_) != [0, 1]:
        raise ValueError("Expected a binary model with class 1 as merchant risk.")
    candidates["model_score"] = model.predict_proba(inputs)[:, 1]
    if not np.isfinite(candidates["model_score"]).all():
        raise ValueError("Model produced an invalid score.")
    candidates = candidates.sort_values(
        ["score_date", "model_score", "merchant_id"], ascending=[True, False, True]
    )
    ranks, selected, cooldown_flags = zip(
        *rank_queue(
            candidates[["score_date", "merchant_id"]].itertuples(
                index=False, name=None
            ),
            last_review,
            limit,
            cooldown,
        ),
        strict=True,
    )
    output = candidates[KEY + ["cutoff_at", "next_payout_cents", "model_score"]].copy()
    output["review_rank"] = pd.array(ranks, dtype="Int32")
    output["selected"] = selected
    output["in_cooldown"] = cooldown_flags
    return output


def score():
    table = f"{GOLD}.merchant_review_{'replay' if mode == 'replay' else 'queue'}"
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} (
            dataset_id STRING NOT NULL, merchant_id STRING NOT NULL, score_date DATE NOT NULL,
            cutoff_at TIMESTAMP NOT NULL, next_payout_cents BIGINT NOT NULL, model_score DOUBLE NOT NULL,
            review_rank INT, selected BOOLEAN NOT NULL, in_cooldown BOOLEAN NOT NULL,
            policy STRING NOT NULL, model_uri STRING NOT NULL, feature_version BIGINT NOT NULL
        ) USING DELTA
    """)
    if mode == "replay":
        version, source, targets = read_replay_features()
        history = {}
        if source.count() != targets.count():
            raise ValueError("Pinned features do not cover the full held-out cohort.")
    else:
        daily = daily_inputs(table)
        if daily is None:
            return
        version, source, history, day = daily
    result = score_candidates(source, history)
    if result.empty:
        if mode == "daily":
            print(f"No eligible merchants on committed cutoff {day}.")
            return
        raise ValueError("No eligible merchants in the pinned test cohort.")
    if mode == "replay":
        verify_replay(result, targets)

    # Rank is nullable for merchants under cooldown. Convert pandas nullable
    # integers explicitly so the output schema is independent of Arrow inference.
    rows = [
        (
            row.dataset_id,
            row.merchant_id,
            as_date(row.score_date),
            pd.Timestamp(row.cutoff_at).to_pydatetime(),
            int(row.next_payout_cents),
            float(row.model_score),
            None if pd.isna(row.review_rank) else int(row.review_rank),
            bool(row.selected),
            bool(row.in_cooldown),
            policy,
            model_uri,
            version,
        )
        for row in result.itertuples(index=False)
    ]
    spark.createDataFrame(rows, spark.table(table).schema).createOrReplaceTempView(
        "merchant_score_batch"
    )
    model_key = "AND t.model_uri = s.model_uri" if mode == "replay" else ""
    spark.sql(f"""
        MERGE INTO {table} t USING merchant_score_batch s
        ON t.dataset_id = s.dataset_id AND t.merchant_id = s.merchant_id AND t.score_date = s.score_date
           {model_key}
        WHEN NOT MATCHED THEN INSERT *
    """)
    print(
        f"Verified {len(result):,} scored merchant-days and {result['selected'].sum():,} reviews in {table}."
    )


score()
