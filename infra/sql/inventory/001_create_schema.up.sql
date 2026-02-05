CREATE SCHEMA IF NOT EXISTS inventory;

-- Таблица остатков товаров
CREATE TABLE IF NOT EXISTS inventory.stocks (
    product_id UUID PRIMARY KEY,
    qty INTEGER NOT NULL DEFAULT 0 CHECK (qty >= 0),
    reserved_qty INTEGER NOT NULL DEFAULT 0 CHECK (reserved_qty >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_stocks_product_id ON inventory.stocks(product_id);

-- Таблица резервирований
CREATE TABLE IF NOT EXISTS inventory.reservations (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id UUID NOT NULL,
    product_id UUID NOT NULL REFERENCES inventory.stocks(product_id),
    qty INTEGER NOT NULL CHECK (qty > 0),
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'reserved', 'released', 'cancelled')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    released_at TIMESTAMPTZ
);

CREATE INDEX idx_reservations_order_id ON inventory.reservations(order_id);
CREATE INDEX idx_reservations_product_id ON inventory.reservations(product_id);
CREATE INDEX idx_reservations_status ON inventory.reservations(status);

-- Таблица для идемпотентности операций
CREATE TABLE IF NOT EXISTS inventory.idempotency_keys (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    key TEXT NOT NULL,
    key_hash TEXT NOT NULL UNIQUE,
    response BYTEA,
    status TEXT NOT NULL DEFAULT 'processing' CHECK (status IN ('processing', 'completed', 'failed')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_idempotency_keys_hash ON inventory.idempotency_keys(key_hash);
CREATE INDEX idx_idempotency_keys_expires ON inventory.idempotency_keys(expires_at);
CREATE INDEX idx_idempotency_keys_status ON inventory.idempotency_keys(status);
