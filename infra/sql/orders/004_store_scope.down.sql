DO $$
BEGIN
    IF EXISTS (SELECT FROM orders.orders WHERE application_id <> '00000000-0000-0000-0000-000000000000')
       OR EXISTS (SELECT FROM orders.outbox WHERE application_id <> '00000000-0000-0000-0000-000000000000')
       OR EXISTS (SELECT FROM orders.payment_inbox) THEN
        RAISE EXCEPTION 'cannot drop order scopes after v2 adoption';
    END IF;
END $$;
DROP TABLE orders.payment_inbox;
ALTER TABLE orders.outbox DROP COLUMN application_id, DROP COLUMN shop_id;
ALTER TABLE orders.orders DROP CONSTRAINT orders_checkout_key,
    ADD CONSTRAINT orders_checkout_key UNIQUE (user_id, checkout_key_hash),
    DROP COLUMN application_id, DROP COLUMN shop_id,
    DROP COLUMN payment_version, DROP COLUMN payment_operation_id, DROP COLUMN payment_operation;
