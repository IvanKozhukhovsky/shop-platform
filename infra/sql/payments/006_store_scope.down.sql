DO $$
BEGIN
    IF EXISTS (SELECT FROM payments.payments WHERE external_order_id IS NOT NULL)
       OR EXISTS (SELECT FROM payments.idempotency_keys WHERE application_id <> '00000000-0000-0000-0000-000000000000')
       OR EXISTS (SELECT FROM payments.outbox WHERE application_id <> '00000000-0000-0000-0000-000000000000') THEN
        RAISE EXCEPTION 'Refusing to discard scoped payment data';
    END IF;
END $$;
ALTER TABLE payments.outbox DROP COLUMN application_id, DROP COLUMN shop_id;
ALTER TABLE payments.idempotency_keys DROP CONSTRAINT idempotency_keys_operation_id_key,
    DROP CONSTRAINT idempotency_keys_pkey, DROP COLUMN application_id, DROP COLUMN shop_id, ADD PRIMARY KEY (key);
ALTER TABLE payments.payments DROP COLUMN application_id, DROP COLUMN shop_id, DROP COLUMN external_order_id,
    DROP COLUMN method_id, DROP COLUMN capture_mode, DROP COLUMN payment_version, DROP COLUMN last_operation_id,
    ALTER COLUMN amount_cents TYPE integer;
