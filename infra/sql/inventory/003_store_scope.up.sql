-- The zero pair is isolated v1 data, including pre-migration stock. A
-- deployment must explicitly reconcile and adopt it before enabling v2.
ALTER TABLE inventory.reservations
    DROP CONSTRAINT reservations_product_id_fkey,
    DROP CONSTRAINT reservation_source_fk;
ALTER TABLE inventory.stocks DROP CONSTRAINT stocks_pkey;
ALTER TABLE inventory.reservation_orders DROP CONSTRAINT reservation_orders_pkey;
ALTER TABLE inventory.idempotency_keys DROP CONSTRAINT idempotency_keys_key_hash_key;

ALTER TABLE inventory.stocks
    ADD COLUMN application_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD COLUMN shop_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD CONSTRAINT stocks_scope CHECK (
        (application_id = '00000000-0000-0000-0000-000000000000') = (shop_id = '00000000-0000-0000-0000-000000000000'));
ALTER TABLE inventory.reservation_orders
    ADD COLUMN application_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD COLUMN shop_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD CONSTRAINT reservation_orders_scope CHECK (
        (application_id = '00000000-0000-0000-0000-000000000000') = (shop_id = '00000000-0000-0000-0000-000000000000'));
ALTER TABLE inventory.reservations
    ADD COLUMN application_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD COLUMN shop_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD CONSTRAINT reservations_scope CHECK (
        (application_id = '00000000-0000-0000-0000-000000000000') = (shop_id = '00000000-0000-0000-0000-000000000000'));
ALTER TABLE inventory.idempotency_keys
    ADD COLUMN application_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD COLUMN shop_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD CONSTRAINT idempotency_keys_scope CHECK (
        (application_id = '00000000-0000-0000-0000-000000000000') = (shop_id = '00000000-0000-0000-0000-000000000000'));
ALTER TABLE inventory.outbox
    ADD COLUMN application_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD COLUMN shop_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD CONSTRAINT outbox_scope CHECK (
        (application_id = '00000000-0000-0000-0000-000000000000') = (shop_id = '00000000-0000-0000-0000-000000000000'));

ALTER TABLE inventory.stocks ADD PRIMARY KEY (application_id, shop_id, product_id);
ALTER TABLE inventory.reservation_orders ADD PRIMARY KEY (application_id, shop_id, order_id, source);
ALTER TABLE inventory.idempotency_keys ADD CONSTRAINT scoped_idempotency_key UNIQUE (application_id, shop_id, key_hash);
ALTER TABLE inventory.reservations
    ADD CONSTRAINT reservation_stock_fk FOREIGN KEY (application_id, shop_id, product_id)
        REFERENCES inventory.stocks (application_id, shop_id, product_id) DEFERRABLE,
    ADD CONSTRAINT reservation_source_fk FOREIGN KEY (application_id, shop_id, order_id, source)
        REFERENCES inventory.reservation_orders (application_id, shop_id, order_id, source) DEFERRABLE;

-- Older inventory.reserved and inventory.insufficient envelopes can already
-- carry a pair, even though the physical stock was shared. Adoption checks it.
ALTER TABLE inventory.outbox ADD CONSTRAINT outbox_event_scope CHECK (
    application_id = '00000000-0000-0000-0000-000000000000' OR (
        payload #>> '{data,application_id}' IS NOT DISTINCT FROM application_id::text AND
        payload #>> '{data,shop_id}' IS NOT DISTINCT FROM shop_id::text));
CREATE INDEX scoped_inventory_pending ON inventory.outbox (application_id, shop_id, id) WHERE processed_at IS NULL;
CREATE INDEX scoped_inventory_aggregate ON inventory.outbox (application_id, shop_id, aggregate_id, id) WHERE processed_at IS NULL;
CREATE INDEX scoped_inventory_reservations ON inventory.reservations (application_id, shop_id, order_id, source);
