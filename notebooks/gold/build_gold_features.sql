-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Point-in-time merchant features
-- MAGIC A cutoff is midnight UTC after the scoring date. A source event must be
-- MAGIC available strictly before that instant. Training outcomes are separate.

-- COMMAND ----------

SET TIME ZONE 'UTC';

-- COMMAND ----------

USE CATALOG payment_risk;

-- COMMAND ----------

USE SCHEMA fraud_gold;

-- COMMAND ----------

-- Fast daily windows are valid for the simulator's same-UTC-day payment
-- feed. Fail explicitly if a future source delivers payments across midnight.
SELECT assert_true(count(*) = 0, 'Late payment requires event-day and availability-day aggregation')
FROM fact_payment WHERE payment_date <> CAST(available_at AS DATE);

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW merchant_windows AS
WITH cash AS (
    SELECT dataset_id, merchant_id, known_date AS business_date, sum(amount_cents) AS known_net,
           -sum(IF(kind = 'dispute', amount_cents, 0)) AS known_disputes,
           -sum(IF(kind = 'refund', amount_cents, 0)) AS known_refunds
    FROM cash_movements GROUP BY dataset_id, merchant_id, known_date
), payment_signals AS (
    SELECT dataset_id, merchant_id, payment_date AS business_date,
           count_if(ip_country <> issuer_country) AS country_mismatches,
           count_if(authentication_status IN ('passed', 'failed')) AS challenged,
           count_if(authentication_status = 'failed') AS auth_failed,
           count(*) - count(DISTINCT payment_reference) AS retries
    FROM fact_payment GROUP BY dataset_id, merchant_id, payment_date
)
SELECT d.dataset_id, d.merchant_id, d.business_date AS score_date,
       CAST(date_add(d.business_date, 1) AS TIMESTAMP) AS cutoff_at,
       sum(coalesce(c.known_net, 0)) OVER lifetime AS known_balance_cents,
       sum(coalesce(c.known_disputes, 0)) OVER last30 AS observed_dispute_cents_30d,
       sum(coalesce(c.known_refunds, 0)) OVER last30 AS observed_refund_cents_30d,
       sum(d.captures) OVER last30 AS captures_30d,
       sum(d.captured_cents) OVER last30 AS captured_cents_30d,
       sum(d.captured_cents) OVER recent AS recent_sales,
       sum(d.captured_cents) OVER preceding AS prior_sales,
       sum(d.attempts) OVER recent AS recent_attempts,
       sum(d.attempts) OVER preceding AS prior_attempts,
       sum(d.declines) OVER recent AS recent_declines,
       sum(d.declines) OVER preceding AS prior_declines,
       sum(s.country_mismatches) OVER recent AS recent_country_mismatches,
       sum(s.auth_failed) OVER recent AS recent_auth_failures,
       sum(s.challenged) OVER recent AS recent_challenged,
       sum(s.retries) OVER recent AS recent_retries,
       count(*) OVER preceding AS history_days
FROM fact_merchant_daily d
LEFT JOIN cash c USING (dataset_id, merchant_id, business_date)
LEFT JOIN payment_signals s USING (dataset_id, merchant_id, business_date)
WINDOW lifetime AS (PARTITION BY dataset_id, merchant_id ORDER BY d.business_date ROWS UNBOUNDED PRECEDING),
       last30 AS (PARTITION BY dataset_id, merchant_id ORDER BY d.business_date ROWS BETWEEN 29 PRECEDING AND CURRENT ROW),
       recent AS (PARTITION BY dataset_id, merchant_id ORDER BY d.business_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW),
       preceding AS (PARTITION BY dataset_id, merchant_id ORDER BY d.business_date ROWS BETWEEN 34 PRECEDING AND 7 PRECEDING);

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW scheduled_reviews AS
WITH schedules AS (
    SELECT dataset_id, merchant_id, CAST(event_at AS DATE) AS score_date,
           sum(amount_cents) AS next_payout_cents
    FROM payment_risk.fraud_silver.payout_events p
    LEFT SEMI JOIN payment_risk.fraud_silver.event_ingestion_runs s USING (dataset_id, release_id)
    WHERE p.status = 'scheduled'
      AND CAST(p.scheduled_at AS DATE) = date_add(CAST(p.event_at AS DATE), 1)
      AND p.available_at < CAST(date_add(CAST(p.event_at AS DATE), 1) AS TIMESTAMP)
    GROUP BY dataset_id, merchant_id, CAST(event_at AS DATE)
)
SELECT w.*, s.next_payout_cents, d.first_date,
       datediff(w.score_date, d.first_date) + 1 AS simulation_day
FROM merchant_windows w
JOIN schedules s USING (dataset_id, merchant_id, score_date)
JOIN committed_dates d USING (dataset_id)
WHERE w.score_date BETWEEN date_add(d.first_date, 35) AND d.last_date;

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW review_profiles AS
WITH changes AS (
    SELECT c.dataset_id, c.record_id AS merchant_id, c.source_at, c.available_at, c.change_id, c.operation,
           from_json(c.after_json, 'status STRING, verification_status STRING, category_code STRING,
              merchant_country STRING, expected_monthly_volume_cents BIGINT,
              expected_avg_transaction_amount_cents BIGINT, onboarded_at TIMESTAMP') AS profile
    FROM payment_risk.fraud_silver.operational_changes c
    LEFT SEMI JOIN payment_risk.fraud_silver.event_ingestion_runs s USING (dataset_id, release_id)
    WHERE c.source_table = 'merchants'
), snapshots AS (
    SELECT r.*, p.operation, p.profile, p.available_at AS profile_known_at
    FROM scheduled_reviews r LEFT JOIN changes p ON r.dataset_id = p.dataset_id AND r.merchant_id = p.merchant_id
        AND p.available_at < r.cutoff_at AND p.source_at < r.cutoff_at
    QUALIFY row_number() OVER (
        PARTITION BY r.dataset_id, r.merchant_id, r.score_date ORDER BY p.source_at DESC, p.change_id DESC
    ) = 1
)
SELECT *, CASE WHEN operation IS NULL THEN 'MISSING_PROFILE'
               WHEN operation = 'DELETE' OR profile.status <> 'active' THEN 'INACTIVE'
               WHEN known_balance_cents <= 0 THEN 'NONPOSITIVE_BALANCE'
               WHEN captures_30d < 30 THEN 'LOW_VOLUME'
               ELSE 'ELIGIBLE' END AS eligibility
FROM snapshots;

-- COMMAND ----------

CREATE OR REPLACE TABLE payout_review_cohort USING DELTA AS
SELECT dataset_id, merchant_id, score_date, cutoff_at, simulation_day, known_balance_cents,
       captures_30d, next_payout_cents, eligibility
FROM review_profiles;

-- COMMAND ----------

CREATE OR REPLACE TABLE merchant_risk_features USING DELTA AS
WITH daily_tokens AS (
    SELECT p.dataset_id, p.merchant_id, CAST(p.event_at AS DATE) AS payment_date,
           hll_sketch_agg(p.card_token) AS cards, hll_sketch_agg(p.device_token) AS devices
    FROM payment_risk.fraud_silver.payment_events p
    LEFT SEMI JOIN payment_risk.fraud_silver.payments f
        ON p.dataset_id = f.dataset_id AND p.event_id = f.event_id AND f.check_status = 'VALID'
    GROUP BY p.dataset_id, p.merchant_id, CAST(p.event_at AS DATE)
), recent_tokens AS (
    -- Merge sketches across the window so repeat cards and devices count once.
    SELECT t.dataset_id, t.merchant_id, r.score_date,
           hll_sketch_estimate(hll_union_agg(t.cards)) AS approx_distinct_cards_7d,
           hll_sketch_estimate(hll_union_agg(t.devices)) AS approx_distinct_devices_7d
    FROM review_profiles r JOIN daily_tokens t ON r.dataset_id = t.dataset_id AND r.merchant_id = t.merchant_id
        AND t.payment_date BETWEEN date_sub(r.score_date, 6) AND r.score_date
    WHERE r.eligibility = 'ELIGIBLE'
    GROUP BY t.dataset_id, t.merchant_id, r.score_date
), accounts AS (
    SELECT c.dataset_id, c.record_id AS account_id, c.source_at, c.available_at, c.change_id, c.operation,
           from_json(coalesce(c.after_json, c.before_json),
              'merchant_id STRING, bank_country STRING, activated_at TIMESTAMP, retired_at TIMESTAMP') AS account
    FROM payment_risk.fraud_silver.operational_changes c
    LEFT SEMI JOIN payment_risk.fraud_silver.event_ingestion_runs s USING (dataset_id, release_id)
    WHERE c.source_table = 'merchant_accounts'
), known_accounts AS (
    SELECT r.dataset_id, r.merchant_id, r.score_date, r.cutoff_at,
           a.account_id, a.account, a.operation, a.available_at
    FROM review_profiles r JOIN accounts a ON r.dataset_id = a.dataset_id AND r.merchant_id = a.account.merchant_id
        AND a.available_at < r.cutoff_at AND a.source_at < r.cutoff_at AND a.account.activated_at < r.cutoff_at
    WHERE r.eligibility = 'ELIGIBLE'
    QUALIFY row_number() OVER (
        PARTITION BY r.dataset_id, r.merchant_id, r.score_date, a.account_id ORDER BY a.source_at DESC, a.change_id DESC
    ) = 1
), active_accounts AS (
    SELECT * FROM known_accounts
    WHERE operation <> 'DELETE' AND (account.retired_at IS NULL OR account.retired_at >= cutoff_at)
    QUALIFY row_number() OVER (
        PARTITION BY dataset_id, merchant_id, score_date ORDER BY account.activated_at DESC, account_id
    ) = 1
), features AS (
    SELECT r.dataset_id, r.merchant_id, r.score_date, r.cutoff_at, r.simulation_day,
           r.profile_known_at, a.available_at AS account_known_at,
           r.captures_30d, r.captured_cents_30d, r.known_balance_cents, r.next_payout_cents,
           r.observed_dispute_cents_30d, r.observed_refund_cents_30d,
           r.recent_attempts, r.prior_attempts, r.history_days < 28 AS short_history,
           try_divide(r.recent_sales * 4.0, r.prior_sales) - 1 AS sales_growth,
           try_divide(r.recent_declines, r.recent_attempts) AS decline_rate_7d,
           try_divide(r.recent_declines, r.recent_attempts) - try_divide(r.prior_declines, r.prior_attempts)
               AS decline_rate_change,
           try_divide(r.recent_country_mismatches, r.recent_attempts) AS country_mismatch_rate,
           try_divide(r.recent_retries, r.recent_attempts) AS retry_share,
           try_divide(r.recent_auth_failures, r.recent_challenged) AS authentication_failure_rate,
           try_divide(r.captured_cents_30d, r.profile.expected_monthly_volume_cents) AS volume_to_expected,
           try_divide(try_divide(r.captured_cents_30d, r.captures_30d), r.profile.expected_avg_transaction_amount_cents)
               AS ticket_to_expected,
           datediff(r.score_date, CAST(r.profile.onboarded_at AS DATE)) AS merchant_tenure_days,
           CASE WHEN CAST(a.account.activated_at AS DATE) > CAST(r.profile.onboarded_at AS DATE)
                THEN datediff(r.score_date, CAST(a.account.activated_at AS DATE)) END AS days_since_account_change,
           a.account.bank_country <> r.profile.merchant_country AS bank_country_mismatch,
           r.profile.verification_status AS verification_status, r.profile.category_code AS category_code,
           CASE WHEN r.prior_sales < 1000000 THEN 'small'
                WHEN r.prior_sales < 10000000 THEN 'medium' ELSE 'large' END AS size_band
    FROM review_profiles r LEFT JOIN active_accounts a USING (dataset_id, merchant_id, score_date)
    WHERE r.eligibility = 'ELIGIBLE'
), peers AS (
    SELECT dataset_id, score_date, category_code, size_band,
           count(sales_growth) AS peer_count, percentile_approx(sales_growth, 0.5) AS peer_growth
    FROM features WHERE NOT short_history GROUP BY dataset_id, score_date, category_code, size_band
), categories AS (
    SELECT dataset_id, score_date, category_code, percentile_approx(sales_growth, 0.5) AS category_growth
    FROM features WHERE NOT short_history GROUP BY dataset_id, score_date, category_code
)
SELECT f.*, coalesce(t.approx_distinct_cards_7d, 0) AS approx_distinct_cards_7d,
       coalesce(t.approx_distinct_devices_7d, 0) AS approx_distinct_devices_7d,
       coalesce(p.peer_count, 0) AS peer_count,
       CASE WHEN p.peer_count >= 5 THEN 'CATEGORY_SIZE'
            WHEN c.category_growth IS NOT NULL THEN 'CATEGORY' ELSE 'UNAVAILABLE' END AS peer_reference,
       f.sales_growth - CASE WHEN p.peer_count >= 5 THEN p.peer_growth ELSE c.category_growth END AS peer_growth_gap
FROM features f LEFT JOIN peers p USING (dataset_id, score_date, category_code, size_band)
LEFT JOIN categories c USING (dataset_id, score_date, category_code)
LEFT JOIN recent_tokens t USING (dataset_id, merchant_id, score_date);

-- COMMAND ----------

SELECT assert_true(count(*) = 0, 'Ineligible, duplicated, or future-known feature row')
FROM (
    SELECT dataset_id, merchant_id, score_date
    FROM merchant_risk_features
    GROUP BY dataset_id, merchant_id, score_date
    HAVING count(*) <> 1 OR min(captures_30d) < 30 OR min(known_balance_cents) <= 0
        OR count_if(profile_known_at >= cutoff_at OR account_known_at >= cutoff_at) > 0
);

-- COMMAND ----------

SELECT eligibility, count(*) AS merchant_days FROM payout_review_cohort GROUP BY eligibility ORDER BY eligibility;

-- COMMAND ----------

-- Publish coverage after feature validation. A completed day may have zero eligible merchants.
CREATE OR REPLACE TABLE merchant_feature_coverage USING DELTA AS
SELECT dataset_id, max(business_date) AS last_date
FROM fact_merchant_daily
GROUP BY dataset_id;
