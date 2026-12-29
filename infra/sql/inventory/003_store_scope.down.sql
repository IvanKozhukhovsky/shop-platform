-- Never collapse multiple stores back into a shared v1 namespace.
DO $rollback$
DECLARE
    zero constant uuid := '00000000-0000-0000-0000-000000000000';
BEGIN
    LOCK TABLE inventory.stocks, inventory.reservation_orders, inventory.reservations,
        inventory.idempotency_keys, inventory.outbox IN ACCESS EXCLUSIVE MODE;
    IF EXISTS (SELECT FROM inventory.stocks WHERE application_id <> zero)
       OR EXISTS (SELECT FROM inventory.reservation_orders WHERE application_id <> zero)
       OR EXISTS (SELECT FROM inventory.reservations WHERE application_id <> zero)
       OR EXISTS (SELECT FROM inventory.idempotency_keys WHERE application_id <> zero)
       OR EXISTS (SELECT FROM inventory.outbox WHERE application_id <> zero) THEN
        RAISE EXCEPTION 'cannot remove store isolation from scoped inventory';
    END IF;
END
$rollback$;

ALTER TABLE inventory.reservations
    DROP CONSTRAINT reservation_stock_fk,
    DROP CONSTRAINT reservation_source_fk;
ALTER TABLE inventory.stocks DROP COLUMN application_id, DROP COLUMN shop_id;
ALTER TABLE inventory.reservation_orders DROP COLUMN application_id, DROP COLUMN shop_id;
ALTER TABLE inventory.reservations DROP COLUMN application_id, DROP COLUMN shop_id;
ALTER TABLE inventory.idempotency_keys DROP COLUMN application_id, DROP COLUMN shop_id;
ALTER TABLE inventory.outbox DROP COLUMN application_id, DROP COLUMN shop_id;

ALTER TABLE inventory.stocks ADD PRIMARY KEY (product_id);
ALTER TABLE inventory.reservation_orders ADD PRIMARY KEY (order_id, source);
ALTER TABLE inventory.idempotency_keys ADD CONSTRAINT idempotency_keys_key_hash_key UNIQUE (key_hash);
ALTER TABLE inventory.reservations
    ADD CONSTRAINT reservations_product_id_fkey FOREIGN KEY (product_id) REFERENCES inventory.stocks (product_id),
    ADD CONSTRAINT reservation_source_fk FOREIGN KEY (order_id, source) REFERENCES inventory.reservation_orders (order_id, source);
