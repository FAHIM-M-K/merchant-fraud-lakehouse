# Databricks notebook source
# MAGIC %md
# MAGIC # Rules benchmark
# MAGIC Run after Gold features. Freeze thresholds for each dataset once its
# MAGIC development period is complete, then replay each evaluation period with
# MAGIC an empty review history. Each signal contributes one point.

# COMMAND ----------

from pyspark.sql import functions as F

gold = "payment_risk.fraud_gold"
policy_version = "rules_v1"

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW rules_ready_datasets AS
# MAGIC SELECT f.dataset_id
# MAGIC FROM payment_risk.fraud_gold.fact_merchant_daily f
# MAGIC JOIN payment_risk.fraud_gold.committed_dates d USING (dataset_id)
# MAGIC GROUP BY f.dataset_id, d.first_date
# MAGIC HAVING datediff(max(f.business_date), d.first_date) >= 179;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW rules_development_thresholds AS
# MAGIC SELECT f.dataset_id, count(*) AS development_rows,
# MAGIC        percentile_approx(f.sales_growth, 0.90) AS sales_growth_limit,
# MAGIC        percentile_approx(f.decline_rate_change, 0.90) AS decline_change_limit
# MAGIC FROM payment_risk.fraud_gold.merchant_risk_features f
# MAGIC JOIN rules_ready_datasets d USING (dataset_id)
# MAGIC WHERE f.simulation_day BETWEEN 36 AND 180 AND NOT f.short_history
# MAGIC GROUP BY f.dataset_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS payment_risk.fraud_gold.rules_v1_thresholds USING DELTA AS
# MAGIC SELECT * FROM rules_development_thresholds WHERE false;

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO payment_risk.fraud_gold.rules_v1_thresholds t
# MAGIC USING rules_development_thresholds s
# MAGIC ON t.dataset_id = s.dataset_id
# MAGIC WHEN NOT MATCHED AND s.sales_growth_limit IS NOT NULL AND s.decline_change_limit IS NOT NULL
# MAGIC THEN INSERT *;

# COMMAND ----------


def rank_reviews(ordered_candidates):
    last_review = {}
    previous_day = None
    for day, merchant in ordered_candidates:
        if day != previous_day:
            rank = 0
            previous_day = day
        previous = last_review.get(merchant)
        if previous is not None and (day - previous).days <= 30:
            yield 0, False, True
            continue
        rank += 1
        selected = rank <= 10
        if selected:
            last_review[merchant] = day
        yield rank, selected, False


def replay_reviews(candidates):
    ordered = candidates.sort_values(
        ["score_date", "rule_score", "merchant_id"], ascending=[True, False, True]
    ).reset_index(drop=True)
    ranks, selected, cooldown = zip(
        *rank_reviews(zip(ordered["score_date"], ordered["merchant_id"], strict=True)),
        strict=True,
    )
    ordered["review_rank"] = ranks
    ordered["selected"] = selected
    ordered["in_cooldown"] = cooldown
    return ordered


features = spark.table(f"{gold}.merchant_risk_features")
thresholds = spark.table(f"{gold}.rules_v1_thresholds")
ready_datasets = spark.table("rules_ready_datasets")
if not ready_datasets.take(1):
    raise ValueError("Complete development days 1 through 180 before freezing thresholds.")
uncovered = (
    ready_datasets.join(
        thresholds.where(
            F.col("sales_growth_limit").isNotNull()
            & F.col("decline_change_limit").isNotNull()
        ),
        "dataset_id",
        "left_anti",
    )
)
if uncovered.take(1):
    raise ValueError("Rules v1 requires development thresholds for every dataset.")

signals = (
    features.join(ready_datasets, "dataset_id", "left_semi")
    .join(thresholds, "dataset_id")
    .withColumn(
        "evaluation_period",
        F.when(F.col("simulation_day").between(36, 180), "development")
        .when(F.col("simulation_day").between(211, 270), "validation")
        .when(F.col("simulation_day").between(301, 365), "test"),
    )
    .where(F.col("evaluation_period").isNotNull())
    .withColumn(
        "sales_growth_flag",
        F.coalesce(
            (F.col("sales_growth") > F.col("sales_growth_limit"))
            & (F.col("sales_growth") > 0)
            & ~F.col("short_history"),
            F.lit(False),
        ),
    )
    .withColumn(
        "decline_jump_flag",
        F.coalesce(
            (F.col("decline_rate_change") > F.col("decline_change_limit"))
            & (F.col("decline_rate_change") > 0)
            & ~F.col("short_history"),
            F.lit(False),
        ),
    )
    .withColumn(
        "account_change_flag",
        F.coalesce(F.col("days_since_account_change").between(0, 7), F.lit(False)),
    )
    .withColumn(
        "rule_score",
        F.col("sales_growth_flag").cast("int")
        + F.col("decline_jump_flag").cast("int")
        + F.col("account_change_flag").cast("int"),
    )
    .select(
        "dataset_id",
        "evaluation_period",
        "merchant_id",
        "score_date",
        "rule_score",
        "sales_growth_flag",
        "decline_jump_flag",
        "account_change_flag",
    )
)
scores = (
    signals.groupBy("dataset_id", "evaluation_period")
    .applyInPandas(
        replay_reviews,
        "dataset_id STRING, evaluation_period STRING, merchant_id STRING, score_date DATE, "
        "rule_score INT, sales_growth_flag BOOLEAN, decline_jump_flag BOOLEAN, account_change_flag BOOLEAN, "
        "review_rank INT, selected BOOLEAN, in_cooldown BOOLEAN",
    )
    .withColumn("policy_version", F.lit(policy_version))
    .withColumn("review_rank", F.when(F.col("review_rank") > 0, F.col("review_rank")))
)
scores.createOrReplaceTempView("rules_scores")
spark.sql(f"""
    CREATE OR REPLACE TABLE {gold}.fact_risk_score USING DELTA AS
    SELECT s.*, f.cutoff_at, f.next_payout_cents
    FROM rules_scores s
    JOIN {gold}.merchant_risk_features f USING (dataset_id, merchant_id, score_date)
""")

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH reviews AS (
# MAGIC     SELECT *, lag(score_date) OVER (
# MAGIC         PARTITION BY dataset_id, evaluation_period, merchant_id ORDER BY score_date
# MAGIC     ) AS previous_review
# MAGIC     FROM payment_risk.fraud_gold.fact_risk_score WHERE selected
# MAGIC ), failures AS (
# MAGIC     SELECT 1 FROM reviews WHERE datediff(score_date, previous_review) <= 30
# MAGIC     UNION ALL
# MAGIC     SELECT 1 FROM reviews GROUP BY dataset_id, score_date HAVING count(*) > 10
# MAGIC )
# MAGIC SELECT assert_true(count(*) = 0, 'Rules review capacity or cooldown violated') FROM failures;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT evaluation_period, count(*) AS scored, count_if(selected) AS selected
# MAGIC FROM payment_risk.fraud_gold.fact_risk_score GROUP BY evaluation_period ORDER BY evaluation_period;
