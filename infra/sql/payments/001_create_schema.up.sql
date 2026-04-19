CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE SCHEMA IF NOT EXISTS payments;

-- Платежи
CREATE TABLE IF NOT EXISTS payments.payments (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id UUID NOT NULL,
    amount_cents INTEGER NOT NULL CHECK (amount_cents > 0),
    currency TEXT NOT NULL DEFAULT 'USD',
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'authorized', 'captured', 'refunded', 'failed')),
    payment_method TEXT,
    transaction_id TEXT,
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    authorized_at TIMESTAMPTZ,
    captured_at TIMESTAMPTZ,
    refunded_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_payments_order_id       ON payments.payments(order_id);
CREATE INDEX IF NOT EXISTS idx_payments_status         ON payments.payments(status);
CREATE INDEX IF NOT EXISTS idx_payments_transaction_id ON payments.payments(transaction_id);
CREATE INDEX IF NOT EXISTS idx_payments_created_at     ON payments.payments(created_at);

-- Outbox для событий
CREATE TABLE IF NOT EXISTS payments.outbox (
    id BIGSERIAL PRIMARY KEY,
    aggregate_id UUID NOT NULL,
    event_type   TEXT NOT NULL,
    payload      JSONB NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processed_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_outbox_created_at   ON payments.outbox(created_at);
CREATE INDEX IF NOT EXISTS idx_outbox_unprocessed  ON payments.outbox(processed_at) WHERE processed_at IS NULL;

-- Идемпотентность (как ожидает код)
CREATE TABLE IF NOT EXISTS payments.idempotency_keys (
    key             TEXT PRIMARY KEY,
    response_status INTEGER    NOT NULL,
    response_body   JSONB      NOT NULL,
    expires_at      TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_idempotency_expires ON payments.idempotency_keys(expires_at);