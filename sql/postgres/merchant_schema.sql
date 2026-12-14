BEGIN;
CREATE SCHEMA IF NOT EXISTS operations;
CREATE EXTENSION IF NOT EXISTS btree_gist;

CREATE TABLE IF NOT EXISTS operations.merchants (
    merchant_id text PRIMARY KEY,
    merchant_name text NOT NULL CHECK (btrim(merchant_name) <> ''),
    category_code text NOT NULL CHECK (category_code ~ '^[0-9]{4}$'),
    merchant_country text NOT NULL CHECK (merchant_country ~ '^[A-Z]{2}$'),
    region text NOT NULL,
    business_type text NOT NULL CHECK (btrim(business_type) <> ''),
    expected_monthly_volume_cents bigint NOT NULL CHECK (expected_monthly_volume_cents > 0),
    expected_avg_transaction_amount_cents bigint NOT NULL
        CHECK (expected_avg_transaction_amount_cents > 0),
    verification_status text NOT NULL CHECK (verification_status IN ('pending', 'verified', 'failed')),
    onboarded_at timestamptz NOT NULL,
    status text NOT NULL CHECK (status IN ('active', 'suspended', 'closed')),
    payout_schedule text NOT NULL CHECK (payout_schedule IN ('daily', 'weekly')),
    updated_at timestamptz NOT NULL CHECK (updated_at >= onboarded_at)
);

CREATE TABLE IF NOT EXISTS operations.merchant_accounts (
    account_id text PRIMARY KEY,
    merchant_id text NOT NULL REFERENCES operations.merchants,
    destination_token text NOT NULL,
    bank_country text NOT NULL CHECK (bank_country ~ '^[A-Z]{2}$'),
    verification_status text NOT NULL CHECK (verification_status IN ('pending', 'verified', 'failed')),
    activated_at timestamptz NOT NULL,
    retired_at timestamptz CHECK (retired_at > activated_at),
    EXCLUDE USING gist (
        merchant_id WITH =,
        tstzrange(activated_at, retired_at, '[)') WITH &&
    )
);

-- Silver checks payment IDs and amounts against captures from Parquet.
CREATE TABLE IF NOT EXISTS operations.disputes (
    dispute_id text PRIMARY KEY,
    merchant_id text NOT NULL REFERENCES operations.merchants,
    payment_id text NOT NULL UNIQUE,
    reason text NOT NULL CHECK (reason IN ('unauthorized', 'delivery', 'other')),
    reason_code text NOT NULL CHECK (btrim(reason_code) <> ''),
    amount_cents bigint NOT NULL CHECK (amount_cents > 0),
    opened_at timestamptz NOT NULL,
    reported_at timestamptz NOT NULL CHECK (reported_at >= opened_at),
    status text NOT NULL CHECK (status IN ('open', 'won', 'lost')),
    resolved_at timestamptz CHECK (resolved_at >= reported_at),
    recovered_amount_cents bigint NOT NULL DEFAULT 0,
    CHECK ((status = 'open') = (resolved_at IS NULL)),
    CHECK (recovered_amount_cents = CASE WHEN status = 'won' THEN amount_cents ELSE 0 END)
);

CREATE INDEX IF NOT EXISTS disputes_by_merchant
    ON operations.disputes (merchant_id, reported_at);
COMMIT;
