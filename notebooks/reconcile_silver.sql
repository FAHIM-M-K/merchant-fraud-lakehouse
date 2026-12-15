-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Merchant history and payment reconciliation
-- MAGIC Run after transform_silver_events. Only committed event batches participate.
-- MAGIC History uses effective times. For historical ML cutoffs, filter the underlying
-- MAGIC changes by available_at before reconstructing what was known at the cutoff.

-- COMMAND ----------

USE CATALOG payment_risk;

-- COMMAND ----------

USE SCHEMA fraud_silver;

-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW committed_changes AS
SELECT c.*
FROM operational_changes c
LEFT SEMI JOIN event_ingestion_runs r USING (dataset_id, release_id);

-- COMMAND ----------

-- A retired account is still needed for transfers made before retirement.
CREATE OR REPLACE TEMP VIEW account_intervals AS
WITH latest AS (
    SELECT dataset_id, record_id AS account_id, operation, source_at,
           from_json(coalesce(after_json, before_json),
             'merchant_id STRING, bank_country STRING, activated_at TIMESTAMP, retired_at TIMESTAMP') AS account
    FROM committed_changes
    WHERE source_table = 'merchant_accounts'
    QUALIFY row_number() OVER (
        PARTITION BY dataset_id, record_id ORDER BY source_at DESC, change_id DESC
    ) = 1
)
SELECT dataset_id, account_id, account.merchant_id, account.bank_country,
       account.activated_at, CASE WHEN operation = 'DELETE'
           THEN least(source_at, account.retired_at) ELSE account.retired_at END AS retired_at
FROM latest;

-- COMMAND ----------

-- Each effective time has one winning profile. Exclude updated_at from the
-- tracked fields so a timestamp-only update cannot create a new version.
CREATE OR REPLACE TEMP VIEW profile_intervals AS
WITH images AS (
    SELECT dataset_id, record_id AS merchant_id, change_id, operation,
           CASE WHEN operation = 'INSERT'
                THEN cast(get_json_object(after_json, '$.onboarded_at') AS TIMESTAMP)
                ELSE source_at END AS effective_at,
           from_json(after_json, 'merchant_name STRING, category_code STRING,
             merchant_country STRING, region STRING, business_type STRING,
             verification_status STRING, status STRING, payout_schedule STRING,
             expected_monthly_volume_cents BIGINT, expected_avg_transaction_amount_cents BIGINT,
             onboarded_at TIMESTAMP') AS profile
    FROM committed_changes
    WHERE source_table = 'merchants'
), winners AS (
    SELECT * FROM images
    QUALIFY row_number() OVER (
        PARTITION BY dataset_id, merchant_id, effective_at ORDER BY change_id DESC
    ) = 1
)
SELECT *, lead(effective_at) OVER (
    PARTITION BY dataset_id, merchant_id ORDER BY effective_at
) AS next_at
FROM winners;

-- COMMAND ----------

-- Reconstruct the small dimension from CDC. A rotation can close one account
-- and open another at exactly the same instant. UNION yields one boundary.
CREATE OR REPLACE TEMP VIEW merchant_versions AS
WITH boundaries AS (
    SELECT dataset_id, merchant_id, effective_at AS t FROM profile_intervals
    UNION
    SELECT dataset_id, merchant_id, activated_at FROM account_intervals
    UNION
    SELECT dataset_id, merchant_id, retired_at FROM account_intervals WHERE retired_at IS NOT NULL
), states AS (
    SELECT b.dataset_id, b.merchant_id, b.t, p.profile, p.operation = 'DELETE' AS is_deleted,
           a.account_id, a.bank_country,
           sha2(to_json(named_struct('profile', p.profile, 'account', a.account_id,
                                    'country', a.bank_country)), 256) AS state_hash
    FROM boundaries b
    JOIN profile_intervals p ON b.dataset_id = p.dataset_id AND b.merchant_id = p.merchant_id
        AND b.t >= p.effective_at AND (p.next_at IS NULL OR b.t < p.next_at)
    LEFT JOIN account_intervals a ON b.dataset_id = a.dataset_id AND b.merchant_id = a.merchant_id
        AND b.t >= a.activated_at AND (a.retired_at IS NULL OR b.t < a.retired_at)
), changed AS (
    SELECT * FROM states
    QUALIFY NOT (state_hash <=> lag(state_hash) OVER (PARTITION BY dataset_id, merchant_id ORDER BY t))
), versions AS (
    SELECT *, lead(t) OVER (PARTITION BY dataset_id, merchant_id ORDER BY t) AS valid_to
    FROM changed
)
SELECT dataset_id, merchant_id,
       sha2(concat_ws('|', dataset_id, merchant_id, cast(unix_micros(t) AS STRING)), 256) AS merchant_sk,
       profile.*, account_id, bank_country, t AS valid_from, valid_to,
       valid_to IS NULL AS is_current, is_deleted, state_hash
FROM versions;

-- COMMAND ----------

SELECT assert_true(count(*) = 0, 'Overlapping account intervals')
FROM (
    SELECT *, lag(coalesce(retired_at, TIMESTAMP '9999-12-31 00:00:00')) OVER (
        PARTITION BY dataset_id, merchant_id ORDER BY activated_at, account_id
    ) AS previous_end
    FROM account_intervals
)
WHERE previous_end > activated_at OR retired_at <= activated_at OR activated_at IS NULL;

-- COMMAND ----------

SELECT assert_true(count(*) = 0, 'Overlapping accounts or missing merchant attributes')
FROM (
    SELECT dataset_id, merchant_id, valid_from
    FROM merchant_versions
    GROUP BY dataset_id, merchant_id, valid_from
    HAVING count(*) > 1 OR valid_from IS NULL
        OR count_if(NOT is_deleted AND (payout_schedule IS NULL OR status IS NULL)) > 0
);

-- COMMAND ----------

SELECT assert_true(count(*) > 0, 'No committed merchant profiles found') FROM profile_intervals;

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS merchant_history USING DELTA AS
SELECT * FROM merchant_versions WHERE false;

-- COMMAND ----------

-- The source is the complete dimension. A late correction can make a former
-- boundary redundant. Remove that version while retaining the original CDC.
MERGE INTO merchant_history t
USING merchant_versions s ON t.merchant_sk = s.merchant_sk
WHEN MATCHED AND (t.state_hash <> s.state_hash OR NOT (t.valid_to <=> s.valid_to))
    THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE;

-- COMMAND ----------

SELECT assert_true(count(*) = 0, 'Invalid merchant version boundaries')
FROM (
    SELECT *, lead(valid_from) OVER (PARTITION BY dataset_id, merchant_id ORDER BY valid_from) AS next_start,
           count_if(is_current) OVER (PARTITION BY dataset_id, merchant_id) AS open_versions
    FROM merchant_history
)
WHERE open_versions <> 1 OR NOT (next_start <=> valid_to) OR valid_to <= valid_from;

-- COMMAND ----------

CREATE OR REPLACE VIEW disputes AS
WITH latest AS (
    SELECT c.dataset_id, c.record_id AS dispute_id, c.operation = 'DELETE' AS is_deleted,
           c.change_id, c.available_at, c.release_id,
           from_json(coalesce(c.after_json, c.before_json),
             'merchant_id STRING, payment_id STRING, reason STRING, reason_code STRING,
              amount_cents BIGINT, opened_at TIMESTAMP, reported_at TIMESTAMP,
              status STRING, resolved_at TIMESTAMP, recovered_amount_cents BIGINT') AS dispute
    FROM operational_changes c
    LEFT SEMI JOIN event_ingestion_runs r USING (dataset_id, release_id)
    WHERE c.source_table = 'disputes'
    QUALIFY row_number() OVER (
        PARTITION BY c.dataset_id, c.record_id ORDER BY c.source_at DESC, c.change_id DESC
    ) = 1
)
SELECT dataset_id, dispute_id, is_deleted, change_id, available_at, release_id, dispute.* FROM latest;

-- COMMAND ----------

CREATE OR REPLACE VIEW payments AS
WITH attempts AS (
    SELECT p.*,
           count(*) OVER (PARTITION BY dataset_id, payment_id) AS payment_count,
           count_if(status = 'captured') OVER (
               PARTITION BY dataset_id, merchant_id, payment_reference
           ) AS captures
    FROM payment_events p
    LEFT SEMI JOIN event_ingestion_runs r USING (dataset_id, release_id)
)
SELECT * EXCEPT (payment_count, captures),
       CASE WHEN payment_count > 1 THEN 'DUPLICATE_PAYMENT_ID'
            WHEN status = 'captured' AND captures > 1 THEN 'MULTIPLE_CAPTURES'
            ELSE 'VALID' END AS check_status
FROM attempts;

-- COMMAND ----------

-- Re-evaluate missing parents whenever the view is read. In this simulation
-- both a refund and a dispute debit the full captured amount.
CREATE OR REPLACE VIEW payment_adjustments AS
WITH adjustments AS (
    SELECT f.dataset_id, f.merchant_id, f.payment_id, f.refund_id AS adjustment_id,
           'refund' AS kind, f.amount_cents, f.event_at, f.release_id
    FROM refund_events f
    LEFT SEMI JOIN event_ingestion_runs r USING (dataset_id, release_id)
    UNION ALL
    SELECT dataset_id, merchant_id, payment_id, dispute_id, 'dispute', amount_cents, reported_at, release_id
    FROM disputes WHERE NOT is_deleted
), checked AS (
    SELECT *, count(*) OVER (PARTITION BY dataset_id, merchant_id, payment_id) AS debits
    FROM adjustments
), parents AS (
    SELECT dataset_id, payment_id, merchant_id, amount_cents, event_at, status, check_status
    FROM payments
    QUALIFY row_number() OVER (PARTITION BY dataset_id, payment_id ORDER BY event_id) = 1
)
SELECT a.* EXCEPT (debits),
       CASE WHEN p.payment_id IS NULL THEN 'PENDING_PAYMENT'
            WHEN p.check_status <> 'VALID' OR p.status <> 'captured' THEN 'INVALID_CAPTURE'
            WHEN p.merchant_id <> a.merchant_id THEN 'MERCHANT_MISMATCH'
            WHEN p.amount_cents <> a.amount_cents THEN 'AMOUNT_MISMATCH'
            WHEN a.event_at < p.event_at THEN 'BEFORE_PAYMENT'
            WHEN a.debits > 1 THEN 'DOUBLE_DEBIT'
            ELSE 'VALID' END AS check_status
FROM checked a
LEFT JOIN parents p ON a.dataset_id = p.dataset_id AND a.payment_id = p.payment_id;

-- COMMAND ----------

CREATE OR REPLACE VIEW payouts AS
WITH stages AS (
    SELECT p.dataset_id, p.payout_id, min(p.merchant_id) AS merchant_id,
           min(p.account_id) AS account_id, min(p.amount_cents) AS amount_cents,
           min(p.scheduled_at) AS scheduled_at, max(p.completed_at) AS completed_at,
           min(p.event_at) FILTER (WHERE p.status = 'scheduled') AS created_at,
           count_if(p.status = 'scheduled') AS scheduled_count,
           count_if(p.status = 'completed') AS completed_count,
           count(DISTINCT p.merchant_id, p.account_id, p.amount_cents, p.scheduled_at) AS variants
    FROM payout_events p
    LEFT SEMI JOIN event_ingestion_runs r USING (dataset_id, release_id)
    GROUP BY p.dataset_id, p.payout_id
)
SELECT s.* EXCEPT (scheduled_count, completed_count, variants),
       CASE WHEN scheduled_count > 1 OR completed_count > 1 THEN 'DUPLICATE_STAGE'
            WHEN variants > 1 THEN 'STAGE_MISMATCH'
            WHEN scheduled_count = 0 OR completed_count = 0 THEN 'PENDING_STAGE'
            WHEN s.completed_at <= s.created_at THEN 'INVALID_SEQUENCE'
            WHEN h.merchant_sk IS NULL THEN 'PENDING_MERCHANT'
            WHEN h.is_deleted OR NOT (h.account_id <=> s.account_id) THEN 'INVALID_DESTINATION'
            ELSE 'VALID' END AS check_status
FROM stages s
LEFT JOIN merchant_history h ON s.dataset_id = h.dataset_id AND s.merchant_id = h.merchant_id
    AND s.completed_at >= h.valid_from AND (h.valid_to IS NULL OR s.completed_at < h.valid_to);

-- COMMAND ----------

SELECT dataset_id, count(*) AS versions, count_if(is_current AND NOT is_deleted) AS active_profiles,
       count_if(NOT is_current) AS historical_versions
FROM merchant_history GROUP BY dataset_id;

-- COMMAND ----------

-- A schedule on the last sales day can still be waiting for the next morning.
SELECT 'payouts' AS entity, check_status, count(*) AS records FROM payouts GROUP BY check_status
UNION ALL
SELECT kind, check_status, count(*) FROM payment_adjustments GROUP BY kind, check_status
UNION ALL
SELECT 'payments', check_status, count(*) FROM payments GROUP BY check_status;
