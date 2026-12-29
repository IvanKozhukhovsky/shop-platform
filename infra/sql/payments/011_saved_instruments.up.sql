-- Neither client secrets nor raw card details belong in the setup journal.
CREATE TABLE payments.instrument_customers (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    connection_id uuid NOT NULL REFERENCES payments.connections(id),
    account_id text NOT NULL,
    owner_id uuid NOT NULL CHECK (owner_id <> '00000000-0000-0000-0000-000000000000'),
    customer_ref text CHECK (customer_ref ~ '^cus_[A-Za-z0-9_]{1,128}$'),
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (connection_id,owner_id),
    UNIQUE (connection_id,owner_id,account_id),
    UNIQUE (account_id,customer_ref)
);
CREATE TABLE payments.saved_instruments (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    setup_id uuid NOT NULL UNIQUE DEFAULT gen_random_uuid(),
    application_id uuid NOT NULL,
    shop_id uuid NOT NULL,
    connection_id uuid NOT NULL,
    account_id text NOT NULL,
    provider_name text NOT NULL DEFAULT 'stripe' CHECK (provider_name='stripe'),
    owner_id uuid NOT NULL,
    key_hash text NOT NULL,
    currency text NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    consent_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL DEFAULT now()+interval '15 minutes',
    intent_ref text CHECK (intent_ref ~ '^seti_[A-Za-z0-9_]{1,128}$'),
    confirmed_at timestamptz,
    method_ref text CHECK (method_ref ~ '^pm_[A-Za-z0-9_]{1,252}$'),
    method_hash text,
    brand text,
    last4 text CHECK (last4 ~ '^[0-9]{4}$'),
    exp_month int CHECK (exp_month BETWEEN 1 AND 12),
    exp_year int CHECK (exp_year BETWEEN 2000 AND 9999),
    revoked_at timestamptz,
    detached_at timestamptz,
    detach_key uuid NOT NULL DEFAULT gen_random_uuid(),
    retry_at timestamptz,
    UNIQUE(application_id,shop_id,owner_id,key_hash),
    UNIQUE(account_id,intent_ref),
    UNIQUE(account_id,method_hash),
    UNIQUE(id,connection_id,owner_id),
    FOREIGN KEY (connection_id,application_id,shop_id,provider_name,account_id)
        REFERENCES payments.connections(id,application_id,shop_id,provider_name,account_id),
    FOREIGN KEY (connection_id,owner_id,account_id) REFERENCES payments.instrument_customers(connection_id,owner_id,account_id),
    CHECK (detached_at IS NULL OR (revoked_at IS NOT NULL AND method_ref IS NULL AND
        intent_ref IS NULL AND brand IS NULL AND last4 IS NULL AND exp_year IS NULL AND exp_month IS NULL)),
    CHECK (confirmed_at IS NULL OR (method_hash IS NOT NULL AND
        (detached_at IS NOT NULL OR (method_ref IS NOT NULL AND brand IS NOT NULL AND
         last4 IS NOT NULL AND exp_year IS NOT NULL AND exp_month IS NOT NULL))))
);
CREATE INDEX instrument_revocations ON payments.saved_instruments(retry_at)
    WHERE revoked_at IS NOT NULL AND detached_at IS NULL;
CREATE INDEX instrument_abandoned ON payments.saved_instruments(expires_at)
    WHERE confirmed_at IS NULL AND revoked_at IS NULL;
CREATE INDEX instrument_token_lookup ON payments.saved_instruments(method_hash)
    WHERE method_hash IS NOT NULL;
CREATE INDEX instrument_expiration ON payments.saved_instruments((exp_year*100+exp_month))
    WHERE confirmed_at IS NOT NULL AND revoked_at IS NULL;
-- Kept apart from public payment state, including event and support payloads.
CREATE TABLE payments.payment_instruments (
    payment_id uuid PRIMARY KEY REFERENCES payments.payments(id),
    connection_id uuid NOT NULL,
    owner_id uuid NOT NULL,
    instrument_id uuid NOT NULL,
    dispatched boolean NOT NULL DEFAULT false,
    FOREIGN KEY (instrument_id,connection_id,owner_id)
        REFERENCES payments.saved_instruments(id,connection_id,owner_id)
);
CREATE INDEX payment_instruments_instrument ON payments.payment_instruments(instrument_id);
