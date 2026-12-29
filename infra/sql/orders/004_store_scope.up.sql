-- The zero pair belongs only to the isolated v1 deployment. It grants no v2 access.
ALTER TABLE orders.orders
    ADD COLUMN application_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD COLUMN shop_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD COLUMN payment_version bigint NOT NULL DEFAULT 0 CHECK (payment_version >= 0),
    ADD COLUMN payment_operation_id uuid,
    ADD COLUMN payment_operation text NOT NULL DEFAULT '',
    ADD CONSTRAINT orders_complete_scope CHECK (
        (application_id = '00000000-0000-0000-0000-000000000000') =
        (shop_id = '00000000-0000-0000-0000-000000000000')),
    DROP CONSTRAINT orders_checkout_key,
    ADD CONSTRAINT orders_checkout_key UNIQUE (application_id, shop_id, user_id, checkout_key_hash);

ALTER TABLE orders.outbox
    ADD COLUMN application_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD COLUMN shop_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD CONSTRAINT orders_outbox_scope CHECK (
        (application_id = '00000000-0000-0000-0000-000000000000' AND
         shop_id = '00000000-0000-0000-0000-000000000000' AND
         NOT (payload ?| ARRAY['application_id', 'shop_id'])) OR
        (application_id <> '00000000-0000-0000-0000-000000000000' AND
         shop_id <> '00000000-0000-0000-0000-000000000000' AND
         payload->>'application_id' IS NOT DISTINCT FROM application_id::text AND
         payload->>'shop_id' IS NOT DISTINCT FROM shop_id::text));
CREATE INDEX orders_outbox_scope_pending ON orders.outbox (application_id, shop_id, id)
    WHERE processed_at IS NULL;

-- Store only a digest, never the payment payload or a client action.
CREATE TABLE orders.payment_inbox (
    application_id uuid NOT NULL,
    shop_id uuid NOT NULL,
    event_id uuid NOT NULL,
    digest bytea NOT NULL,
    PRIMARY KEY (application_id, shop_id, event_id)
);
