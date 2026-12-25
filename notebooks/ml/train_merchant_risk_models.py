# Databricks notebook source
# ruff: noqa: E402
# MAGIC %md
# MAGIC # Train and compare merchant risk models
# MAGIC Run after Gold features, rules scoring, and fraud labels. Train on development,
# MAGIC choose on validation, and compare the locked policy with rules on test.
# MAGIC This is a separate training workflow, run against one synthetic dataset at a time.
# MAGIC Databricks already provides scikit-learn (including logistic regression)
# MAGIC and the MLflow client. The install cell adds the three extra model libraries.

# COMMAND ----------

# MAGIC %pip install xgboost==3.1.2 lightgbm==4.6.0 catboost==1.2.8

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

from collections import Counter
from time import perf_counter

import mlflow
import mlflow.sklearn
import numpy as np
import pandas as pd
from catboost import CatBoostClassifier
from lightgbm import LGBMClassifier
from mlflow.models import infer_signature
from pyspark.sql import functions as F
from sklearn.compose import ColumnTransformer
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, precision_recall_curve
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import FunctionTransformer, OneHotEncoder, StandardScaler
from sklearn.utils.class_weight import compute_sample_weight
from xgboost import XGBClassifier

GOLD = "payment_risk.fraud_gold"
LABEL_VERSION = "fraud_30d_v1"
RULES_VERSION = "rules_v1"
SEED = 42
MAX_ROWS = 500_000
REVIEW_LIMIT = 10
REVIEW_CAPACITIES = (REVIEW_LIMIT, 25, 50, 100)
COOLDOWN_DAYS = 30
KEY = ["dataset_id", "merchant_id", "score_date"]
PERIODS = {
    "development": (36, 180),
    "validation": (211, 270),
    "test": (301, 365),
}

# IDs, timestamps, rule scores and every outcome column stay outside this list.
BASE_NUMERIC = [
    "captures_30d",
    "recent_attempts",
    "short_history",
    "sales_growth",
    "decline_rate_7d",
    "decline_rate_change",
    "country_mismatch_rate",
    "retry_share",
    "authentication_failure_rate",
    "volume_to_expected",
    "ticket_to_expected",
    "merchant_tenure_days",
    "days_since_account_change",
    "bank_country_mismatch",
    "peer_growth_gap",
    "peer_count",
]
AMOUNT_COLUMNS = [
    "captured_cents_30d",
    "observed_dispute_cents_30d",
    "observed_refund_cents_30d",
    "next_payout_cents",
    "known_balance_cents",
]
TOKEN_COUNTS = ["approx_distinct_cards_7d", "approx_distinct_devices_7d"]
CATEGORICAL = ["category_code", "size_band", "verification_status", "peer_reference"]
RAW_FEATURES = BASE_NUMERIC + AMOUNT_COLUMNS + TOKEN_COUNTS + CATEGORICAL
DERIVED_NUMERIC = [
    "log_captured_cents_30d",
    "payout_to_balance",
    "observed_dispute_to_volume",
    "observed_refund_to_volume",
    "cards_per_attempt",
    "devices_per_attempt",
]
NUMERIC = BASE_NUMERIC + DERIVED_NUMERIC

# COMMAND ----------


def derive_features(frame):
    def ratio(numerator, denominator):
        return frame[numerator].div(frame[denominator].where(frame[denominator] > 0))

    result = frame[BASE_NUMERIC + CATEGORICAL].copy()
    result["log_captured_cents_30d"] = np.log1p(
        frame["captured_cents_30d"].clip(lower=0)
    )
    result["payout_to_balance"] = ratio("next_payout_cents", "known_balance_cents")
    # These compare amounts observed during the window. They are exposure
    # indicators, not dispute/refund rates for the capture cohort.
    result["observed_dispute_to_volume"] = ratio(
        "observed_dispute_cents_30d", "captured_cents_30d"
    )
    result["observed_refund_to_volume"] = ratio(
        "observed_refund_cents_30d", "captured_cents_30d"
    )
    result["cards_per_attempt"] = ratio("approx_distinct_cards_7d", "recent_attempts")
    result["devices_per_attempt"] = ratio(
        "approx_distinct_devices_7d", "recent_attempts"
    )
    return result.replace([np.inf, -np.inf], np.nan)


def make_pipeline(estimator, scale_numeric=False):
    numeric_steps = [
        (
            "impute",
            SimpleImputer(
                strategy="median", add_indicator=True, keep_empty_features=True
            ),
        )
    ]
    if scale_numeric:
        numeric_steps.append(("scale", StandardScaler()))
    categories = Pipeline(
        [
            ("impute", SimpleImputer(strategy="constant", fill_value="unknown")),
            ("encode", OneHotEncoder(handle_unknown="ignore", sparse_output=False)),
        ]
    )
    return Pipeline(
        [
            ("derive_features", FunctionTransformer(derive_features)),
            (
                "preprocess",
                ColumnTransformer(
                    [
                        ("numeric", Pipeline(numeric_steps), NUMERIC),
                        ("categorical", categories, CATEGORICAL),
                    ]
                ),
            ),
            ("classifier", estimator),
        ]
    )


def snapshot(table):
    name = f"{GOLD}.{table}"
    version = int(spark.sql(f"DESCRIBE HISTORY {name} LIMIT 1").first()["version"])
    return spark.sql(f"SELECT * FROM {name} VERSION AS OF {version}"), version


def assert_unique(frame, name):
    if frame.groupBy(*KEY).count().where(F.col("count") != 1).take(1):
        raise ValueError(f"{name} has duplicate merchant-day keys.")


features, feature_version = snapshot("merchant_risk_features")
labels, label_table_version = snapshot("merchant_fraud_labels")
rules, rules_table_version = snapshot("fact_risk_score")
evidence, evidence_version = snapshot("fraud_label_disputes")

dbutils.widgets.text("dataset_id", "merchant_full_42")
dbutils.widgets.text("source_commit", "")
dbutils.widgets.dropdown("register_model", "no", ["no", "yes"])
dataset_id = dbutils.widgets.get("dataset_id").strip()
source_commit = dbutils.widgets.get("source_commit").strip()
register_model = dbutils.widgets.get("register_model") == "yes"
features = features.where(F.col("dataset_id") == dataset_id)
labels = labels.where(
    (F.col("dataset_id") == dataset_id)
    & (F.col("label_version") == LABEL_VERSION)
    & F.col("evaluation_period").isin(list(PERIODS))
)
rules = rules.where(
    (F.col("dataset_id") == dataset_id) & (F.col("policy_version") == RULES_VERSION)
).select(*KEY, "rule_score", "selected")
for source, name in [
    (features, "Gold features"),
    (labels, "Labels"),
    (rules, "Rules scores"),
]:
    assert_unique(source, name)

label_columns = [
    *KEY,
    "evaluation_period",
    "label_status",
    "fraud_label",
    "outcome_end",
    "disputed_payments",
    "disputed_principal_cents",
    F.col("cutoff_at").alias("label_cutoff_at"),
    F.col("captured_payments").alias("label_capture_count"),
]
joined = (
    features.select(*KEY, "simulation_day", "cutoff_at", *RAW_FEATURES)
    .join(labels.select(*label_columns), KEY, "full_outer")
    .where(
        F.col("evaluation_period").isNotNull()
        | F.col("simulation_day").between(36, 180)
        | F.col("simulation_day").between(211, 270)
        | F.col("simulation_day").between(301, 365)
    )
    .join(rules.withColumnRenamed("selected", "rules_selected"), KEY, "left")
)
if joined.where(
    F.col("simulation_day").isNull()
    | F.col("evaluation_period").isNull()
    | F.col("rule_score").isNull()
    | F.col("rules_selected").isNull()
    | ~F.col("cutoff_at").eqNullSafe(F.col("label_cutoff_at"))
    | ~F.col("captures_30d").eqNullSafe(F.col("label_capture_count"))
    | ~F.col("label_status").eqNullSafe(F.lit("MATURE"))
    | F.col("fraud_label").isNull()
    | ~F.col("fraud_label").isin(0, 1)
).take(1):
    raise ValueError(
        "Gold features, mature labels and rules must cover the same cutoffs."
    )

data = (
    joined.drop("label_cutoff_at", "label_capture_count", "label_status")
    .limit(MAX_ROWS + 1)
    .toPandas()
)
if data.empty or len(data) > MAX_ROWS:
    raise ValueError(
        f"Expected a compact merchant-day matrix of 1 to {MAX_ROWS:,} rows."
    )
data["score_date"] = pd.to_datetime(data["score_date"])
data["outcome_end"] = pd.to_datetime(data["outcome_end"])
data = data.sort_values(KEY).reset_index(drop=True)
for name in RAW_FEATURES:
    if name in CATEGORICAL:
        data[name] = data[name].astype(object).where(data[name].notna(), np.nan)
    else:
        data[name] = pd.to_numeric(data[name], errors="raise").astype("float64")
splits = {name: data.loc[data["evaluation_period"].eq(name)].copy() for name in PERIODS}
for name, (first_day, last_day) in PERIODS.items():
    split = splits[name]
    if (
        split.empty
        or split["fraud_label"].nunique() != 2
        or set(split["simulation_day"]) != set(range(first_day, last_day + 1))
    ):
        raise ValueError(f"{name} needs every expected day and both label classes.")
for earlier, later in zip(
    ("development", "validation"), ("validation", "test"), strict=True
):
    if splits[earlier]["outcome_end"].max() >= splits[later]["score_date"].min():
        raise ValueError(f"{earlier} outcomes overlap the {later} decision dates.")

# COMMAND ----------


def review_indices(ordered_rows, review_limit=REVIEW_LIMIT):
    last_review = {}
    day_counts = Counter()
    for index, day, merchant in ordered_rows:
        previous = last_review.get(merchant)
        if day_counts[day] >= review_limit or (
            previous is not None and (day - previous).days <= COOLDOWN_DAYS
        ):
            continue
        day_counts[day] += 1
        last_review[merchant] = day
        yield index


def select_reviews(scored, score_column, review_limit=REVIEW_LIMIT):
    ordered = scored.sort_values(
        ["score_date", score_column, "merchant_id"], ascending=[True, False, True]
    )
    return scored.index.isin(
        list(
            review_indices(
                ordered[["score_date", "merchant_id"]].itertuples(), review_limit
            )
        )
    )


def read_evidence(split):
    links = (
        evidence.where(F.col("dataset_id") == dataset_id)
        .join(
            spark.createDataFrame(
                [(day.date(),) for day in split["score_date"].drop_duplicates()],
                "score_date date",
            ),
            "score_date",
            "left_semi",
        )
        .select(*KEY, "dispute_id", "amount_cents")
        .limit(MAX_ROWS + 1)
        .toPandas()
    )
    if len(links) > MAX_ROWS:
        raise ValueError("Too many dispute links for local review evaluation.")
    links["score_date"] = pd.to_datetime(links["score_date"])
    links = links.merge(split[KEY], on=KEY, how="inner", validate="many_to_one")
    if (
        links.groupby(["dataset_id", "dispute_id"])["amount_cents"]
        .nunique()
        .gt(1)
        .any()
    ):
        raise ValueError("A dispute has conflicting principal across merchant-days.")
    totals = links.groupby(KEY).agg(
        linked_payments=("dispute_id", "size"), linked_cents=("amount_cents", "sum")
    )
    checked = split.set_index(KEY).join(totals)
    if (
        not checked["disputed_payments"].eq(checked["linked_payments"].fillna(0)).all()
        or not checked["disputed_principal_cents"]
        .eq(checked["linked_cents"].fillna(0))
        .all()
    ):
        raise ValueError(
            "Dispute evidence does not reconcile to labels at the same cutoff."
        )
    return links


def review_queue_metrics(reviews, positive_reviews, eligible_positive_days):
    """Measure decisions made under the daily capacity and cooldown."""
    metrics = {
        "reviews": reviews,
        "positive_reviews": positive_reviews,
        "false_alerts": reviews - positive_reviews,
        "missed_positive_days": eligible_positive_days - positive_reviews,
        "eligible_positive_days": eligible_positive_days,
    }
    if reviews:
        metrics["review_precision"] = positive_reviews / reviews
    if eligible_positive_days:
        metrics["review_recall"] = positive_reviews / eligible_positive_days
    if reviews + eligible_positive_days:
        metrics["review_f1"] = 2 * positive_reviews / (reviews + eligible_positive_days)
    return metrics


def calculate_metrics(split, scores, links, review_limit=REVIEW_LIMIT):
    scored = split[KEY + ["fraud_label"]].copy()
    scored["score"] = scores
    selected = scored.loc[select_reviews(scored, "score", review_limit)]
    selected_links = links.merge(selected[KEY], on=KEY, how="inner")
    dispute_key = ["dataset_id", "dispute_id"]
    covered_cents = int(
        selected_links.drop_duplicates(dispute_key)["amount_cents"].sum()
    )
    eligible_cents = int(links.drop_duplicates(dispute_key)["amount_cents"].sum())
    metrics = {
        **review_queue_metrics(
            len(selected),
            int(selected["fraud_label"].sum()),
            int(scored["fraud_label"].sum()),
        ),
        "average_precision": float(
            average_precision_score(scored["fraud_label"], scores)
        ),
        "covered_principal_cents": covered_cents,
        "eligible_principal_cents": eligible_cents,
    }
    if eligible_cents:
        metrics["value_coverage"] = covered_cents / eligible_cents
    return metrics, selected


def compare_capacities(period, policy, split, scores, links, default_metrics):
    """Replay each budget independently; its selections affect future cooldowns."""
    for limit in REVIEW_CAPACITIES:
        metrics = default_metrics
        if limit != REVIEW_LIMIT:
            metrics, _ = calculate_metrics(split, scores, links, limit)
        yield {"period": period, "policy": policy, "daily_limit": limit, **metrics}


def log_curve(split, probabilities, name):
    precision, recall, _ = precision_recall_curve(split["fraud_label"], probabilities)
    mlflow.log_table(
        pd.DataFrame({"precision": precision, "recall": recall}),
        artifact_file=f"{name}_precision_recall.json",
    )


def log_metrics(prefix, metrics):
    mlflow.log_metrics({f"{prefix}_{key}": val for key, val in metrics.items()})


def verify_rules_replay(split):
    if not np.array_equal(
        select_reviews(split, "rule_score"),
        split["rules_selected"].to_numpy(dtype=bool),
    ):
        raise ValueError(
            "Rules baseline uses different review selections from this job."
        )


def diagnostic_rows():
    rows = []
    for name in ("development", "validation"):
        split = splits[name]
        for month, group in split.groupby(split["score_date"].dt.strftime("%Y-%m")):
            positive = group.loc[group["fraud_label"].eq(1)]
            rows.append(
                {
                    "period": name,
                    "month": month,
                    "merchant_days": len(group),
                    "positive_days": len(positive),
                    "positive_merchants": positive["merchant_id"].nunique(),
                    "positive_rate": len(positive) / len(group),
                }
            )
    return pd.DataFrame(rows)


def cohort_report(split, selected):
    cohort = split[
        KEY + ["fraud_label", "size_band", "category_code", "merchant_tenure_days"]
    ].merge(
        selected[KEY].assign(selected=True), on=KEY, how="left", validate="one_to_one"
    )
    cohort["selected"] = cohort["selected"].eq(True)
    cohort["positive_review"] = cohort["selected"] & cohort["fraud_label"].eq(1)
    cohort["tenure"] = pd.cut(
        cohort["merchant_tenure_days"],
        [-np.inf, 90, 365, np.inf],
        labels=["0–90 days", "91–365 days", "over 365 days"],
    )
    reports = []
    for field in ("size_band", "category_code", "tenure"):
        grouped = (
            cohort.groupby(field, observed=True)
            .agg(
                merchant_days=("fraud_label", "size"),
                positive_days=("fraud_label", "sum"),
                reviews=("selected", "sum"),
                positive_reviews=("positive_review", "sum"),
            )
            .reset_index()
            .rename(columns={field: "group"})
        )
        grouped["segment"] = field
        grouped["group"] = grouped["group"].astype(str)
        reports.append(grouped)
    return pd.concat(reports, ignore_index=True)


# COMMAND ----------

train, validation, test = (
    splits[name] for name in ("development", "validation", "test")
)
weights = compute_sample_weight("balanced", train["fraud_label"])
validation_links = read_evidence(validation)
verify_rules_replay(validation)
estimators = {
    "logistic_regression": LogisticRegression(max_iter=500, random_state=SEED),
    "xgboost": XGBClassifier(
        n_estimators=180,
        max_depth=4,
        learning_rate=0.05,
        subsample=0.85,
        colsample_bytree=0.85,
        tree_method="hist",
        n_jobs=2,
        random_state=SEED,
        eval_metric="logloss",
    ),
    "lightgbm": LGBMClassifier(
        n_estimators=180,
        num_leaves=15,
        learning_rate=0.05,
        colsample_bytree=0.85,
        n_jobs=2,
        random_state=SEED,
        verbosity=-1,
    ),
    "catboost": CatBoostClassifier(
        iterations=180,
        depth=5,
        learning_rate=0.05,
        thread_count=2,
        random_seed=SEED,
        verbose=False,
        allow_writing_files=False,
    ),
}
user = spark.sql("SELECT current_user() AS username").first()["username"]
mlflow.set_experiment(f"/Users/{user}/merchant-fraud-model-selection")
mlflow.autolog(disable=True)

summary = []
capacity_summary = []
winner = "rules"
winner_model = None
rules_metrics, _ = calculate_metrics(
    validation, validation["rule_score"], validation_links
)
best_precision = rules_metrics["review_precision"]

with mlflow.start_run(run_name=f"merchant-review-{dataset_id}") as comparison:
    mlflow.log_params(
        {
            "dataset_id": dataset_id,
            "label_version": LABEL_VERSION,
            "rules_version": RULES_VERSION,
            "review_limit": REVIEW_LIMIT,
            "comparison_capacities": ",".join(map(str, REVIEW_CAPACITIES)),
            "cooldown_days": COOLDOWN_DAYS,
            "random_seed": SEED,
            "features_delta_version": feature_version,
            "labels_delta_version": label_table_version,
            "rules_delta_version": rules_table_version,
            "evidence_delta_version": evidence_version,
            "source_commit": source_commit or "not supplied",
            "training_weights": "balanced",
            "test_outcome_end": test["outcome_end"].max().date().isoformat(),
        }
    )
    mlflow.log_dict(
        {"periods": PERIODS, "inputs": RAW_FEATURES, "derived": DERIVED_NUMERIC},
        "training_contract.json",
    )
    mlflow.log_table(
        diagnostic_rows(), artifact_file="development_validation_cohorts.json"
    )
    mlflow.log_dict(
        {
            col: float(rate)
            for col, rate in derive_features(train[RAW_FEATURES]).isna().mean().items()
        },
        "development_missing_rates.json",
    )

    for name, column in [
        ("rules", "rule_score"),
        ("volume_only", "captured_cents_30d"),
    ]:
        result, _ = calculate_metrics(validation, validation[column], validation_links)
        summary.append({"period": "validation", "policy": name, **result})
        capacity_summary.extend(
            compare_capacities(
                "validation",
                name,
                validation,
                validation[column],
                validation_links,
                result,
            )
        )
        log_metrics(f"validation_{name}", result)

    for name, estimator in estimators.items():
        with mlflow.start_run(run_name=name, nested=True):
            mlflow.log_params(
                {key: str(val) for key, val in estimator.get_params().items()}
            )
            pipeline = make_pipeline(
                estimator, scale_numeric=name == "logistic_regression"
            )
            started = perf_counter()
            pipeline.fit(
                train[RAW_FEATURES],
                train["fraud_label"],
                classifier__sample_weight=weights,
            )
            mlflow.log_metric("fit_seconds", perf_counter() - started)
            probabilities = pipeline.predict_proba(validation[RAW_FEATURES])[:, 1]
            result, _ = calculate_metrics(validation, probabilities, validation_links)
            summary.append({"period": "validation", "policy": name, **result})
            capacity_summary.extend(
                compare_capacities(
                    "validation",
                    name,
                    validation,
                    probabilities,
                    validation_links,
                    result,
                )
            )
            log_metrics("validation", result)
            log_curve(validation, probabilities, "validation")
            # Exact ties preserve rules, then the earlier, simpler candidate.
            if result["review_precision"] > best_precision:
                best_precision = result["review_precision"]
                winner, winner_model = name, pipeline

    mlflow.set_tag("selected_policy", winner)
    mlflow.set_tag("selection_metric", "validation review precision")
    model_uri = None
    if winner_model is not None:
        sample = train[RAW_FEATURES].head(5)
        expected = winner_model.predict_proba(sample)
        logged = mlflow.sklearn.log_model(
            winner_model,
            name="merchant_risk_model",
            input_example=sample,
            signature=infer_signature(sample, expected),
            pyfunc_predict_fn="predict_proba",
            serialization_format="cloudpickle",
        )
        model_uri = logged.model_uri
        winner_model = mlflow.sklearn.load_model(model_uri)
        np.testing.assert_allclose(winner_model.predict_proba(sample), expected)
        classifier = winner_model.named_steps["classifier"]
        if winner == "logistic_regression":
            importance = np.abs(classifier.coef_[0])
        else:
            importance = classifier.feature_importances_
        model_features = winner_model.named_steps["preprocess"].get_feature_names_out()
        mlflow.log_table(
            pd.DataFrame({"feature": model_features, "importance": importance})
            .sort_values("importance", ascending=False)
            .head(20)
            .reset_index(drop=True),
            artifact_file="selected_model_importance.json",
        )

    # The validation winner is logged and frozen before test scores are generated.
    verify_rules_replay(test)
    test_links = read_evidence(test)
    scores = {"rules": test["rule_score"], "volume_only": test["captured_cents_30d"]}
    if winner_model is not None:
        scores[winner] = winner_model.predict_proba(test[RAW_FEATURES])[:, 1]
        log_curve(test, scores[winner], "test")
    for name, probabilities in scores.items():
        result, selected = calculate_metrics(test, probabilities, test_links)
        log_metrics(f"test_{name}", result)
        summary.append({"period": "test", "policy": name, **result})
        capacity_summary.extend(
            compare_capacities("test", name, test, probabilities, test_links, result)
        )
        if name == winner:
            report = test[KEY + ["fraud_label"]].copy()
            report["score"] = probabilities
            report["selected"] = report.index.isin(selected.index)
            cases = report.loc[
                report["selected"].ne(report["fraud_label"].eq(1))
            ].copy()
            cases["case"] = np.where(
                cases["selected"], "false_alert", "missed_positive"
            )
            cases = cases.sort_values("score", ascending=False).groupby("case").head(10)
            mlflow.log_table(
                cases.reset_index(drop=True), artifact_file="test_review_examples.json"
            )
            mlflow.log_table(
                cohort_report(test, selected), artifact_file="test_segments.json"
            )

    results = pd.DataFrame(summary)
    mlflow.log_table(results, artifact_file="policy_comparison.json")
    mlflow.log_table(
        pd.DataFrame(capacity_summary), artifact_file="review_capacity_comparison.json"
    )
    print(f"MLflow comparison run: {comparison.info.run_id}")
    print(f"Policy selected on validation: {winner}")
    if model_uri is not None:
        print(f"Reloaded MLflow model: {model_uri}")
        if register_model:
            mlflow.set_registry_uri("databricks-uc")
            version = mlflow.register_model(model_uri, f"{GOLD}.merchant_risk_model")
            print(f"Registered {version.name} version {version.version}")
    print(results.to_string(index=False))
