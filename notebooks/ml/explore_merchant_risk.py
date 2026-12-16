# Databricks notebook source
# MAGIC %md
# MAGIC # Explore merchant risk features
# MAGIC Run after Gold features and fraud labels, before model selection.
# MAGIC This notebook reads mature development rows only.

# COMMAND ----------

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from pyspark.sql import functions as F

GOLD = "payment_risk.fraud_gold"
KEY = ["dataset_id", "merchant_id", "score_date"]
PLOT_FEATURES = {
    "sales_growth": "Sales growth",
    "decline_rate_change": "Decline-rate change",
    "payout_to_balance": "Next payout / available balance",
    "peer_growth_gap": "Sales growth vs. peers",
}
dbutils.widgets.text("dataset_id", "merchant_full_42")
dataset_id = dbutils.widgets.get("dataset_id").strip()

# COMMAND ----------

labels = (
    spark.table(f"{GOLD}.merchant_fraud_labels")
    .where(
        (F.col("dataset_id") == dataset_id)
        & (F.col("label_version") == "fraud_30d_v1")
        & (F.col("evaluation_period") == "development")
        & (F.col("label_status") == "MATURE")
    )
    .select(*KEY, "fraud_label")
)
features = (
    spark.table(f"{GOLD}.merchant_risk_features")
    .where(
        (F.col("dataset_id") == dataset_id) & F.col("simulation_day").between(36, 180)
    )
    .select(
        *KEY,
        "category_code",
        "size_band",
        "merchant_tenure_days",
        "sales_growth",
        "decline_rate_change",
        "peer_growth_gap",
        "days_since_account_change",
        "authentication_failure_rate",
        "known_balance_cents",
        "next_payout_cents",
    )
    .withColumn(
        "payout_to_balance",
        F.expr("try_divide(next_payout_cents, known_balance_cents)"),
    )
)
for frame, name in [(labels, "development labels"), (features, "development features")]:
    if frame.groupBy(*KEY).count().where(F.col("count") != 1).take(1):
        raise ValueError(f"Duplicate merchant-day keys in {name}.")

joined = features.join(labels, KEY, "full_outer")
if joined.where(
    F.col("fraud_label").isNull() | F.col("known_balance_cents").isNull()
).take(1):
    raise ValueError(
        "Development labels and features must cover the same merchant-days."
    )
eda = joined.limit(250_001).toPandas()
if eda.empty or len(eda) > 250_000 or set(eda["fraud_label"]) != {0, 1}:
    raise ValueError("Expected a compact development cohort with both label classes.")
eda["score_date"] = pd.to_datetime(eda["score_date"])
eda["tenure_band"] = pd.cut(
    eda["merchant_tenure_days"],
    [-np.inf, 90, 365, np.inf],
    labels=["Up to 90 days", "91–365 days", "Over 365 days"],
)
eda["month"] = eda["score_date"].dt.to_period("M").astype(str)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check label prevalence and concentration
# MAGIC A merchant can be positive at several overlapping cutoffs. Inspect distinct
# MAGIC positive merchants alongside the percentage of positive decisions.

# COMMAND ----------

monthly = eda.groupby("month").agg(
    decisions=("fraud_label", "size"),
    positive_days=("fraud_label", "sum"),
)
positive = eda.loc[eda["fraud_label"].eq(1)]
monthly["positive_merchants"] = positive.groupby("month")["merchant_id"].nunique()
monthly["positive_merchants"] = monthly["positive_merchants"].fillna(0).astype(int)
monthly["positive_pct"] = 100 * monthly["positive_days"] / monthly["decisions"]
print(monthly.round(3).to_string())

concentration = positive.groupby("merchant_id").size().sort_values(ascending=False)
fig, (rate_ax, contribution_ax) = plt.subplots(1, 2, figsize=(12, 4))
rate_ax.bar(monthly.index, monthly["positive_pct"], color="#2563eb")
rate_ax.set(
    title="Positive decisions by development month", ylabel="Percent of decisions"
)
contribution_ax.plot(
    np.arange(1, len(concentration) + 1),
    100 * concentration.cumsum() / concentration.sum(),
    color="#7c3aed",
)
contribution_ax.set(
    title="Concentration of positive decisions",
    xlabel="Positive merchants, ordered by positive days",
    ylabel="Cumulative percent of positive days",
)
fig.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compare feature distributions
# MAGIC The curves show the share of observations at or below each value. The x-axis
# MAGIC shows the pooled development 1st to 99th percentile for readability.
# MAGIC The table includes missingness and the full range. These plots do not cap
# MAGIC features or establish whether a feature will improve validation performance.

# COMMAND ----------

numeric = list(PLOT_FEATURES)
for feature in numeric + ["days_since_account_change", "authentication_failure_rate"]:
    eda[feature] = pd.to_numeric(eda[feature], errors="raise").replace(
        [np.inf, -np.inf], np.nan
    )
summary = eda[numeric].describe(percentiles=[0.01, 0.5, 0.99]).T
summary["missing_pct"] = 100 * eda[numeric].isna().mean()
print(summary.round(3).to_string())

fig, axes = plt.subplots(2, 2, figsize=(12, 7), sharey=True)
for ax, (feature, title) in zip(axes.flat, PLOT_FEATURES.items(), strict=True):
    values = eda[feature].dropna()
    ax.set(title=title, ylabel="Cumulative share", ylim=(0, 1.02))
    if values.empty:
        ax.text(0.5, 0.5, "No observed values", ha="center", transform=ax.transAxes)
        continue
    low, high = values.quantile([0.01, 0.99])
    for label, name, color in [(0, "Negative", "#2563eb"), (1, "Positive", "#ea580c")]:
        group = np.sort(
            eda.loc[eda["fraud_label"].eq(label), feature].dropna().to_numpy()
        )
        if group.size:
            ax.step(
                group,
                np.arange(1, group.size + 1) / group.size,
                where="post",
                label=name,
                color=color,
            )
    if low < high:
        ax.set_xlim(low, high)
    ax.legend()
fig.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check missingness and segment support
# MAGIC Compare the denominators alongside percentages. Missing account-change time can
# MAGIC mean no prior rotation. Missing authentication failure rate can mean no
# MAGIC authentication attempts. Confirm the cause before imputing either as zero.

# COMMAND ----------

missing_fields = numeric + ["days_since_account_change", "authentication_failure_rate"]
missingness = (
    100 * eda[missing_fields].isna().groupby(eda["tenure_band"], observed=True).mean()
)
print("Missing feature percent by tenure band")
print(missingness.round(1).to_string())
ax = missingness.T.plot.barh(
    figsize=(10, 5), xlabel="Percent missing", ylabel="Feature"
)
ax.set_title("Missing feature values by merchant tenure")
ax.figure.tight_layout()
plt.show()

for segment in ["size_band", "category_code"]:
    groups = eda.groupby(segment, dropna=False)
    support = groups.agg(
        decisions=("fraud_label", "size"),
        merchants=("merchant_id", "nunique"),
        positive_days=("fraud_label", "sum"),
    )
    support["positive_merchants"] = positive.groupby(segment, dropna=False)[
        "merchant_id"
    ].nunique()
    support["positive_merchants"] = support["positive_merchants"].fillna(0).astype(int)
    support["positive_pct"] = 100 * support["positive_days"] / support["decisions"]
    print(f"Development support by {segment}")
    print(support.round(3).to_string())
