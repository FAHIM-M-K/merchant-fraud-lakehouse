-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Gold reporting
-- MAGIC Run after Silver reconciliation. Monetary flows are in integer cents.
-- MAGIC Payment capture is sales activity. Funds become available two UTC days later.

-- COMMAND ----------

SET TIME ZONE 'UTC';

-- COMMAND ----------

USE CATALOG payment_risk;

-- COMMAND ----------

USE SCHEMA fraud_gold;

-- COMMAND ----------

CREATE OR REPLACE VIEW committed_dates AS
SELECT b.dataset_id, min(b.first_date) AS first_date, max(b.last_date) AS last_date
FROM payment_risk.fraud_bronze.ingestion_runs b
JOIN payment_risk.fraud_silver.event_ingestion_runs s USING (dataset_id, release_id)
WHERE b.status = 'SUCCESS'
GROUP BY b.dataset_id;

-- COMMAND ----------

SELECT assert_true(count(*) = 0, 'Gold requires contiguous, successfully transformed releases')
FROM (
    SELECT b.*, lag(b.last_date) OVER (PARTITION BY b.dataset_id ORDER BY b.first_date) AS previous_end
    FROM payment_risk.fraud_bronze.ingestion_runs b
    LEFT JOIN payment_risk.fraud_silver.event_ingestion_runs s USING (dataset_id, release_id)
    WHERE b.status = 'SUCCESS'
    QUALIFY s.release_id IS NULL OR (previous_end IS NOT NULL AND b.first_date <> date_add(previous_end, 1))
);

-- COMMAND ----------

SELECT assert_true(count(*) > 0, 'Gold requires at least one completed Silver release')
FROM committed_dates;

-- COMMAND ----------

CREATE OR REPLACE VIEW dim_date AS
SELECT d AS date_key, year(d) AS calendar_year, month(d) AS calendar_month, dayofweek(d) AS day_of_week
FROM (
    SELECT explode(sequence(min(first_date), max(last_date))) AS d FROM committed_dates
);

-- COMMAND ----------

CREATE OR REPLACE VIEW dim_merchant AS
SELECT * FROM payment_risk.fraud_silver.merchant_history;

-- COMMAND ----------

CREATE OR REPLACE VIEW fact_payment AS
SELECT p.dataset_id, p.merchant_id, h.merchant_sk, p.payment_id, p.payment_reference,
       p.event_at, p.available_at, CAST(p.event_at AS DATE) AS payment_date,
       p.status, p.amount_cents, p.currency, p.issuer_country, p.ip_country, p.authentication_status
FROM payment_risk.fraud_silver.payments p
LEFT JOIN dim_merchant h ON h.dataset_id = p.dataset_id AND h.merchant_id = p.merchant_id
    AND p.event_at >= h.valid_from AND (h.valid_to IS NULL OR p.event_at < h.valid_to)
WHERE p.check_status = 'VALID';

-- COMMAND ----------

CREATE OR REPLACE VIEW fact_dispute AS
SELECT d.dataset_id, d.merchant_id, p.merchant_sk, d.dispute_id, d.payment_id, p.event_at AS captured_at,
       d.opened_at, d.reported_at, d.resolved_at, d.status, d.reason, d.amount_cents, d.recovered_amount_cents
FROM payment_risk.fraud_silver.disputes d
JOIN payment_risk.fraud_silver.payment_adjustments a
    ON a.dataset_id = d.dataset_id AND a.merchant_id = d.merchant_id AND a.adjustment_id = d.dispute_id
JOIN fact_payment p ON p.dataset_id = d.dataset_id AND p.payment_id = d.payment_id
WHERE a.kind = 'dispute' AND a.check_status = 'VALID' AND NOT d.is_deleted;

-- COMMAND ----------

CREATE OR REPLACE VIEW fact_payout AS
SELECT p.*, h.merchant_sk
FROM payment_risk.fraud_silver.payouts p
LEFT JOIN dim_merchant h ON h.dataset_id = p.dataset_id AND h.merchant_id = p.merchant_id
    AND p.created_at >= h.valid_from AND (h.valid_to IS NULL OR p.created_at < h.valid_to);

-- COMMAND ----------

-- Keep the date each movement was effective and the date it could first be
-- used for a decision. Read CDC change images for availability of disputes and recoveries.
CREATE OR REPLACE VIEW cash_movements AS
WITH adjustments AS (
    SELECT a.* FROM payment_risk.fraud_silver.payment_adjustments a WHERE a.check_status = 'VALID'
), dispute_changes AS (
    SELECT c.dataset_id, c.record_id AS dispute_id, c.available_at, c.change_id, c.operation,
           CAST(get_json_object(c.after_json, '$.resolved_at') AS TIMESTAMP) AS resolved_at,
           CAST(get_json_object(c.after_json, '$.recovered_amount_cents') AS BIGINT)
               - coalesce(CAST(get_json_object(c.before_json, '$.recovered_amount_cents') AS BIGINT), 0)
               AS recovery_delta
    FROM payment_risk.fraud_silver.operational_changes c
    LEFT SEMI JOIN payment_risk.fraud_silver.event_ingestion_runs r USING (dataset_id, release_id)
    WHERE c.source_table = 'disputes'
), reports AS (
    SELECT * FROM dispute_changes WHERE operation = 'INSERT'
    QUALIFY row_number() OVER (PARTITION BY dataset_id, dispute_id ORDER BY change_id) = 1
)
SELECT dataset_id, merchant_id, 'settlement' AS kind, date_add(payment_date, 2) AS movement_date,
       greatest(date_add(payment_date, 2), CAST(available_at AS DATE)) AS known_date, amount_cents
FROM fact_payment WHERE status = 'captured'
UNION ALL
SELECT a.dataset_id, a.merchant_id, 'refund', CAST(a.event_at AS DATE), CAST(r.available_at AS DATE), -a.amount_cents
FROM adjustments a
JOIN payment_risk.fraud_silver.refund_events r
    ON r.dataset_id = a.dataset_id AND r.refund_id = a.adjustment_id AND r.release_id = a.release_id
WHERE a.kind = 'refund'
UNION ALL
SELECT a.dataset_id, a.merchant_id, 'dispute', CAST(a.event_at AS DATE), CAST(d.available_at AS DATE), -a.amount_cents
FROM adjustments a JOIN reports d ON d.dataset_id = a.dataset_id AND d.dispute_id = a.adjustment_id
WHERE a.kind = 'dispute'
UNION ALL
SELECT a.dataset_id, a.merchant_id, 'recovery', CAST(d.resolved_at AS DATE),
       CAST(d.available_at AS DATE), d.recovery_delta
FROM adjustments a JOIN dispute_changes d ON d.dataset_id = a.dataset_id AND d.dispute_id = a.adjustment_id
WHERE a.kind = 'dispute' AND d.recovery_delta <> 0
UNION ALL
SELECT p.dataset_id, p.merchant_id, 'payout', CAST(p.completed_at AS DATE), CAST(e.available_at AS DATE), -p.amount_cents
FROM fact_payout p
JOIN payment_risk.fraud_silver.payout_events e
   ON e.dataset_id = p.dataset_id AND e.payout_id = p.payout_id AND e.status = 'completed'
LEFT SEMI JOIN payment_risk.fraud_silver.event_ingestion_runs r ON e.dataset_id = r.dataset_id AND e.release_id = r.release_id
WHERE p.check_status = 'VALID';

-- COMMAND ----------

-- In merchant CDC rows, record_id is the merchant's source primary key.
-- Start each merchant on their first observed day and include inactive days.
CREATE OR REPLACE VIEW merchant_calendar AS
SELECT p.dataset_id, p.merchant_id,
       explode(sequence(p.first_day, d.last_date)) AS business_date
FROM (
    SELECT c.dataset_id, c.record_id AS merchant_id,
           min(greatest(CAST(c.source_at AS DATE), CAST(c.available_at AS DATE))) AS first_day
    FROM payment_risk.fraud_silver.operational_changes c
    LEFT SEMI JOIN payment_risk.fraud_silver.event_ingestion_runs s USING (dataset_id, release_id)
    WHERE c.source_table = 'merchants' AND c.operation = 'INSERT'
    GROUP BY c.dataset_id, c.record_id
) p
JOIN committed_dates d USING (dataset_id)
WHERE p.first_day <= d.last_date;

-- COMMAND ----------

-- Aggregate every input before joining to the calendar. These compact tables
-- are reproducible snapshots of completed Silver batches.
CREATE OR REPLACE TABLE fact_merchant_daily USING DELTA AS
WITH sales AS (
    SELECT dataset_id, merchant_id, payment_date AS business_date,
           count(*) AS attempts, count_if(status = 'declined') AS declines, count_if(status = 'captured') AS captures,
           sum(IF(status = 'captured', amount_cents, 0)) AS captured_cents
    FROM fact_payment GROUP BY dataset_id, merchant_id, payment_date
), movements AS (
    SELECT dataset_id, merchant_id, movement_date AS business_date,
           sum(IF(kind = 'settlement', amount_cents, 0)) AS settled_cents,
           -sum(IF(kind = 'refund', amount_cents, 0)) AS refunded_cents,
           -sum(IF(kind = 'dispute', amount_cents, 0)) AS disputed_cents,
           sum(IF(kind = 'recovery', amount_cents, 0)) AS recovered_cents,
           -sum(IF(kind = 'payout', amount_cents, 0)) AS paid_out_cents,
           sum(amount_cents) AS net_movement_cents
    FROM cash_movements GROUP BY dataset_id, merchant_id, movement_date
), schedules AS (
    SELECT dataset_id, merchant_id, CAST(created_at AS DATE) AS business_date,
           sum(amount_cents) AS next_payout_cents
    FROM fact_payout
    WHERE check_status IN ('VALID', 'PENDING_STAGE') AND CAST(scheduled_at AS DATE) = date_add(CAST(created_at AS DATE), 1)
    GROUP BY dataset_id, merchant_id, CAST(created_at AS DATE)
), daily AS (
    SELECT c.*, coalesce(s.attempts, 0) AS attempts, coalesce(s.declines, 0) AS declines,
           coalesce(s.captures, 0) AS captures, coalesce(s.captured_cents, 0) AS captured_cents,
           coalesce(m.settled_cents, 0) AS settled_cents, coalesce(m.refunded_cents, 0) AS refunded_cents,
           coalesce(m.disputed_cents, 0) AS disputed_cents, coalesce(m.recovered_cents, 0) AS recovered_cents,
           coalesce(m.paid_out_cents, 0) AS paid_out_cents, coalesce(m.net_movement_cents, 0) AS net_movement_cents,
           coalesce(p.next_payout_cents, 0) AS next_payout_cents
    FROM merchant_calendar c
    LEFT JOIN sales s USING (dataset_id, merchant_id, business_date)
    LEFT JOIN movements m USING (dataset_id, merchant_id, business_date)
    LEFT JOIN schedules p USING (dataset_id, merchant_id, business_date)
), balances AS (
    SELECT *,
           sum(net_movement_cents) OVER ledger AS closing_balance_cents,
           sum(captured_cents - settled_cents) OVER ledger AS pending_settlement_cents
    FROM daily
    WINDOW ledger AS (PARTITION BY dataset_id, merchant_id ORDER BY business_date ROWS UNBOUNDED PRECEDING)
)
SELECT *, closing_balance_cents - net_movement_cents AS opening_balance_cents FROM balances;

-- COMMAND ----------

-- Compare the aggregate fact with its source movements for the observed dates.
WITH expected AS (
    SELECT m.dataset_id, m.movement_date, sum(m.amount_cents) AS cents
    FROM cash_movements m JOIN committed_dates d USING (dataset_id)
    WHERE m.movement_date BETWEEN d.first_date AND d.last_date
    GROUP BY m.dataset_id, m.movement_date
), actual AS (
    SELECT dataset_id, business_date AS movement_date, sum(net_movement_cents) AS cents
    FROM fact_merchant_daily GROUP BY dataset_id, business_date
)
SELECT assert_true(count(*) = 0, 'Gold daily movement differs from Silver')
FROM actual FULL OUTER JOIN expected USING (dataset_id, movement_date)
WHERE coalesce(actual.cents, 0) <> coalesce(expected.cents, 0);

-- COMMAND ----------

SELECT d.dataset_id, d.last_date, count(*) AS merchants,
       sum(f.closing_balance_cents) AS portfolio_closing_balance_cents
FROM fact_merchant_daily f JOIN committed_dates d ON f.dataset_id = d.dataset_id AND f.business_date = d.last_date
GROUP BY d.dataset_id, d.last_date;
