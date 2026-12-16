-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Build 30-day merchant fraud labels
-- MAGIC Run after Gold features. Keep outcome fields out of model inputs.
-- MAGIC A cutoff is midnight UTC after the score date.

-- COMMAND ----------

SET TIME ZONE 'UTC';

-- COMMAND ----------

USE CATALOG payment_risk;

-- COMMAND ----------

USE SCHEMA fraud_gold;

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW label_release_ranges AS
SELECT b.dataset_id, b.first_date, b.last_date,
       lag(b.last_date) OVER (PARTITION BY b.dataset_id ORDER BY b.first_date) AS previous_end
FROM payment_risk.fraud_bronze.ingestion_runs b
LEFT SEMI JOIN payment_risk.fraud_silver.event_ingestion_runs s
    ON b.dataset_id = s.dataset_id AND b.release_id = s.release_id
WHERE b.status = 'SUCCESS';

-- COMMAND ----------

SELECT assert_true(count(*) = 0, 'Committed label input ranges overlap or have a gap')
FROM label_release_ranges
WHERE previous_end IS NOT NULL AND first_date <> date_add(previous_end, 1);

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW label_cutoffs AS
WITH coverage AS (
    SELECT dataset_id, min(first_date) AS first_date, max(last_date) AS last_date
    FROM label_release_ranges GROUP BY dataset_id
)
SELECT f.dataset_id, f.merchant_id, f.score_date, f.cutoff_at, f.simulation_day,
       f.captures_30d AS expected_captures, date_sub(f.score_date, 29) AS capture_start,
       date_add(f.score_date, 1) AS outcome_start, date_add(f.score_date, 30) AS outcome_end,
       coalesce(c.first_date <= date_sub(f.score_date, 29)
           AND c.last_date >= date_add(f.score_date, 30), false) AS is_mature,
       CASE WHEN f.simulation_day BETWEEN 36 AND 180 THEN 'development'
            WHEN f.simulation_day BETWEEN 211 AND 270 THEN 'validation'
            WHEN f.simulation_day BETWEEN 301 AND 365 THEN 'test'
            ELSE 'gap' END AS evaluation_period
FROM merchant_risk_features f
LEFT JOIN coverage c USING (dataset_id)
WHERE f.simulation_day BETWEEN 36 AND 365;

-- COMMAND ----------

SELECT assert_true(count(*) > 0 AND count_if(
    expected_captures IS NULL OR expected_captures < 30
    OR NOT (cutoff_at <=> CAST(outcome_start AS TIMESTAMP))
) = 0, 'Expected eligible features with a midnight UTC cutoff')
FROM label_cutoffs;

-- COMMAND ----------

-- Store a payment once and reconstruct membership for overlapping cutoffs.
CREATE TABLE IF NOT EXISTS fraud_label_capture_index (
    dataset_id STRING NOT NULL,
    merchant_id STRING NOT NULL,
    payment_id STRING NOT NULL,
    capture_date DATE NOT NULL,
    available_at TIMESTAMP NOT NULL,
    amount_cents BIGINT NOT NULL
) USING DELTA;

-- COMMAND ----------

MERGE INTO fraud_label_capture_index t
USING (
    SELECT dataset_id, merchant_id, payment_id, payment_date AS capture_date,
           available_at, amount_cents
    FROM fact_payment WHERE status = 'captured'
) s
ON t.dataset_id = s.dataset_id AND t.merchant_id = s.merchant_id AND t.payment_id = s.payment_id
WHEN NOT MATCHED THEN INSERT *;

-- COMMAND ----------

-- Group captures by day to avoid materializing every cutoff-to-payment pair.
CREATE OR REPLACE TEMP VIEW label_denominators AS
WITH daily_captures AS (
    SELECT dataset_id, merchant_id, capture_date, CAST(available_at AS DATE) AS known_date,
           count(*) AS captures
    FROM fraud_label_capture_index
    GROUP BY dataset_id, merchant_id, capture_date, CAST(available_at AS DATE)
)
SELECT c.dataset_id, c.merchant_id, c.score_date, coalesce(sum(d.captures), 0) AS captured_payments
FROM label_cutoffs c
LEFT JOIN daily_captures d ON c.dataset_id = d.dataset_id AND c.merchant_id = d.merchant_id
    AND d.capture_date BETWEEN c.capture_start AND c.score_date AND d.known_date <= c.score_date
GROUP BY c.dataset_id, c.merchant_id, c.score_date;

-- COMMAND ----------

SELECT assert_true(count(*) = 0, 'Capture cohort disagrees with Gold features')
FROM label_cutoffs c JOIN label_denominators d USING (dataset_id, merchant_id, score_date)
WHERE d.captured_payments <> c.expected_captures;

-- COMMAND ----------

-- The original report fixes the principal. Later status and recoveries are excluded.
CREATE OR REPLACE TEMP VIEW original_dispute_reports AS
WITH first_reports AS (
    SELECT c.dataset_id, c.record_id AS dispute_id, c.available_at,
           from_json(c.after_json, 'merchant_id STRING, payment_id STRING, reason STRING,
                     reported_at TIMESTAMP, amount_cents BIGINT') AS report
    FROM payment_risk.fraud_silver.operational_changes c
    LEFT SEMI JOIN payment_risk.fraud_silver.event_ingestion_runs s
        ON c.dataset_id = s.dataset_id AND c.release_id = s.release_id
    WHERE c.source_table = 'disputes' AND c.operation = 'INSERT'
    QUALIFY row_number() OVER (PARTITION BY c.dataset_id, c.record_id ORDER BY c.change_id) = 1
)
SELECT dataset_id, dispute_id, available_at, report.merchant_id, report.payment_id,
       report.reported_at, report.amount_cents
FROM first_reports
WHERE report.reason = 'unauthorized';

-- COMMAND ----------

-- Date coverage implies report completeness under the simulator's daily contract.
SELECT assert_true(count(*) = 0, 'Unauthorized report violates the daily reporting contract')
FROM original_dispute_reports
WHERE merchant_id IS NULL OR payment_id IS NULL OR amount_cents IS NULL
   OR amount_cents <= 0 OR reported_at IS NULL OR available_at IS NULL
   OR available_at < reported_at OR CAST(available_at AS DATE) <> CAST(reported_at AS DATE);

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW matched_label_disputes AS
WITH linked AS (
    SELECT d.dataset_id, d.merchant_id, d.payment_id, d.dispute_id, d.reported_at,
           d.amount_cents, p.capture_date, p.available_at AS payment_known_at
    FROM original_dispute_reports d
    JOIN fraud_label_capture_index p
        ON p.dataset_id = d.dataset_id AND p.merchant_id = d.merchant_id
        AND p.payment_id = d.payment_id AND p.amount_cents = d.amount_cents
)
SELECT c.dataset_id, c.merchant_id, c.score_date, d.payment_id, d.dispute_id,
       d.reported_at, d.amount_cents
FROM label_cutoffs c
JOIN linked d ON c.dataset_id = d.dataset_id AND c.merchant_id = d.merchant_id
    AND d.capture_date BETWEEN c.capture_start AND c.score_date
    AND d.payment_known_at < c.cutoff_at
    AND CAST(d.reported_at AS DATE) BETWEEN c.outcome_start AND c.outcome_end
WHERE c.is_mature
QUALIFY row_number() OVER (
    PARTITION BY c.dataset_id, c.merchant_id, c.score_date, d.payment_id
    ORDER BY d.reported_at, d.dispute_id
) = 1;

-- COMMAND ----------

CREATE OR REPLACE TABLE fraud_label_disputes USING DELTA AS
SELECT * FROM matched_label_disputes;

-- COMMAND ----------

CREATE OR REPLACE TABLE merchant_fraud_labels USING DELTA AS
WITH outcomes AS (
    SELECT dataset_id, merchant_id, score_date, count(*) AS disputed_payments,
           sum(amount_cents) AS disputed_principal_cents
    FROM fraud_label_disputes GROUP BY dataset_id, merchant_id, score_date
)
SELECT c.dataset_id, c.merchant_id, c.score_date, c.cutoff_at, c.simulation_day, c.evaluation_period,
       c.capture_start, c.outcome_start, c.outcome_end, 'fraud_30d_v1' AS label_version,
       IF(c.is_mature, 'MATURE', 'PENDING') AS label_status,
       p.captured_payments,
       IF(c.is_mature, coalesce(o.disputed_payments, 0), NULL) AS disputed_payments,
       IF(c.is_mature, coalesce(o.disputed_principal_cents, 0), NULL) AS disputed_principal_cents,
       IF(c.is_mature, try_divide(coalesce(o.disputed_payments, 0), p.captured_payments), NULL) AS dispute_rate,
       CASE WHEN c.is_mature THEN CAST(
           coalesce(o.disputed_payments, 0) >= 3 AND coalesce(o.disputed_principal_cents, 0) >= 50000
           AND 100 * coalesce(o.disputed_payments, 0) >= p.captured_payments AS INT
       ) END AS fraud_label
FROM label_cutoffs c
JOIN label_denominators p USING (dataset_id, merchant_id, score_date)
LEFT JOIN outcomes o USING (dataset_id, merchant_id, score_date);

-- COMMAND ----------

-- Filter by dataset, merchant and score date to inspect one decision.
CREATE OR REPLACE VIEW fraud_label_capture_members AS
SELECT l.dataset_id, l.merchant_id, l.score_date, p.payment_id, p.capture_date,
       p.available_at, p.amount_cents
FROM merchant_fraud_labels l
JOIN fraud_label_capture_index p
    ON l.dataset_id = p.dataset_id AND l.merchant_id = p.merchant_id
    AND p.capture_date BETWEEN l.capture_start AND l.score_date AND p.available_at < l.cutoff_at;

-- COMMAND ----------

SELECT assert_true(count(*) = 0, 'Duplicate label or inconsistent outcome')
FROM (
    SELECT dataset_id, merchant_id, score_date
    FROM merchant_fraud_labels
    GROUP BY dataset_id, merchant_id, score_date
    HAVING count(*) <> 1 OR count_if(disputed_payments > captured_payments
        OR (label_status = 'PENDING' AND fraud_label IS NOT NULL)
        OR (label_status = 'MATURE' AND fraud_label IS NULL)) > 0
);

-- COMMAND ----------

SELECT evaluation_period, label_status, count(*) AS merchant_days,
       count_if(fraud_label = 1) AS positive_days,
       count(DISTINCT IF(fraud_label = 1, merchant_id, NULL)) AS positive_merchants
FROM merchant_fraud_labels
GROUP BY evaluation_period, label_status
ORDER BY evaluation_period, label_status;
