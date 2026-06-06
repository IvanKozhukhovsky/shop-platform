-- Track which PSP owns the payment (for capture/refund routing and ops)
ALTER TABLE payments.payments ADD COLUMN IF NOT EXISTS provider_name TEXT NOT NULL DEFAULT 'mock';

CREATE INDEX IF NOT EXISTS idx_payments_provider_name ON payments.payments(provider_name);
