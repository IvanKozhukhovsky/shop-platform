DROP INDEX IF EXISTS payments.idx_payments_provider_name;
ALTER TABLE payments.payments DROP COLUMN IF EXISTS provider_name;
