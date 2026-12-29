-- The zero pair belongs exclusively to a legacy v1 deployment.
ALTER TABLE catalog.products
    ADD COLUMN application_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD COLUMN shop_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD COLUMN currency text NOT NULL DEFAULT '',
    DROP CONSTRAINT products_sku_key,
    ADD CONSTRAINT products_scoped_sku UNIQUE (application_id, shop_id, sku),
    ADD CONSTRAINT products_scope CHECK (
        (application_id = '00000000-0000-0000-0000-000000000000' AND
         shop_id = '00000000-0000-0000-0000-000000000000' AND currency = '') OR
        (application_id <> '00000000-0000-0000-0000-000000000000' AND
         shop_id <> '00000000-0000-0000-0000-000000000000' AND currency ~ '^[A-Z]{3}$'));

ALTER TABLE catalog.outbox
    ADD COLUMN event_id uuid NOT NULL DEFAULT gen_random_uuid() UNIQUE,
    ADD COLUMN application_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD COLUMN shop_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD CONSTRAINT catalog_outbox_scope CHECK (
        (application_id = '00000000-0000-0000-0000-000000000000' AND
         shop_id = '00000000-0000-0000-0000-000000000000' AND
         NOT (payload ?| ARRAY['application_id','shop_id','currency'])) OR
        (application_id <> '00000000-0000-0000-0000-000000000000' AND
         shop_id <> '00000000-0000-0000-0000-000000000000' AND
         payload->>'application_id' IS NOT DISTINCT FROM application_id::text AND
         payload->>'shop_id' IS NOT DISTINCT FROM shop_id::text AND
         payload->>'product_id' IS NOT DISTINCT FROM aggregate_id::text AND
         COALESCE(payload->>'currency','') ~ '^[A-Z]{3}$'));

CREATE INDEX catalog_scoped_pending ON catalog.outbox (application_id, shop_id, id) WHERE processed_at IS NULL;
