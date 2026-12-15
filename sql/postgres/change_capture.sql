BEGIN;

CREATE SCHEMA IF NOT EXISTS cdc;

CREATE TABLE IF NOT EXISTS cdc.change_log (
    change_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    dataset_id text,
    batch_date date,
    source_table text NOT NULL,
    operation text NOT NULL CHECK (operation IN ('INSERT', 'UPDATE', 'DELETE')),
    record_id text NOT NULL,
    source_at timestamptz NOT NULL,
    available_at timestamptz NOT NULL,
    captured_at timestamptz NOT NULL,
    before_row jsonb,
    after_row jsonb,
    CHECK ((dataset_id IS NULL) = (batch_date IS NULL)),
    CHECK (available_at >= source_at)
);

CREATE INDEX IF NOT EXISTS change_log_replay_batch
    ON cdc.change_log (dataset_id, batch_date, change_id);

CREATE OR REPLACE FUNCTION cdc.record_change()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    prior jsonb;
    current_row jsonb;
    captured timestamptz := clock_timestamp();
    effective timestamptz :=
        COALESCE(NULLIF(current_setting('merchant_risk.source_at', true), '')::timestamptz, captured);
BEGIN
    IF TG_OP <> 'INSERT' THEN
        prior := to_jsonb(OLD);
    END IF;
    IF TG_OP <> 'DELETE' THEN
        current_row := to_jsonb(NEW);
    END IF;
    IF TG_OP = 'UPDATE' AND prior = current_row THEN
        RETURN NULL;
    END IF;

    INSERT INTO cdc.change_log (
        dataset_id, batch_date, source_table, operation, record_id,
        source_at, available_at, captured_at, before_row, after_row
    ) VALUES (
        NULLIF(current_setting('merchant_risk.dataset_id', true), ''),
        NULLIF(current_setting('merchant_risk.batch_date', true), '')::date,
        TG_TABLE_NAME, TG_OP, COALESCE(current_row, prior) ->> TG_ARGV[0],
        effective, effective, captured, prior, current_row
    );
    RETURN NULL;
END;
$$;

CREATE OR REPLACE TRIGGER capture_merchant
AFTER INSERT OR UPDATE OR DELETE ON operations.merchants
FOR EACH ROW EXECUTE FUNCTION cdc.record_change('merchant_id');

CREATE OR REPLACE TRIGGER capture_merchant_account
AFTER INSERT OR UPDATE OR DELETE ON operations.merchant_accounts
FOR EACH ROW EXECUTE FUNCTION cdc.record_change('account_id');

CREATE OR REPLACE TRIGGER capture_dispute
AFTER INSERT OR UPDATE OR DELETE ON operations.disputes
FOR EACH ROW EXECUTE FUNCTION cdc.record_change('dispute_id');

COMMIT;
