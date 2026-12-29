-- Refuse to discard unsettled operations or to mislabel an intermediate status.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM payments.idempotency_keys WHERE response_status=0)
       OR EXISTS (SELECT 1 FROM payments.payments WHERE status IN ('requires_action','processing','refund_pending')) THEN
        RAISE EXCEPTION 'Settle pending payment operations before rollback';
    END IF;
END $$;
ALTER TABLE payments.outbox DROP COLUMN event_id;
ALTER TABLE payments.idempotency_keys DROP COLUMN payment_id, DROP COLUMN operation, DROP COLUMN request_hash,
    DROP COLUMN operation_id, DROP COLUMN lease_id, DROP COLUMN retry_at;
DROP INDEX payments.payments_provider_reference;
ALTER TABLE payments.payments DROP CONSTRAINT payments_status_check;
ALTER TABLE payments.payments DROP COLUMN refund_id, DROP COLUMN refund_key_hash, DROP COLUMN next_check_at,
    ADD CONSTRAINT payments_status_check CHECK (status IN ('pending','authorized','captured','refunded','failed','voided'));
