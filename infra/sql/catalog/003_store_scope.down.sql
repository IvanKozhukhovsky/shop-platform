DO $$
BEGIN
    IF EXISTS (SELECT FROM catalog.products WHERE application_id <> '00000000-0000-0000-0000-000000000000')
       OR EXISTS (SELECT FROM catalog.outbox WHERE application_id <> '00000000-0000-0000-0000-000000000000') THEN
        RAISE EXCEPTION 'cannot drop catalog scopes after v2 adoption';
    END IF;
END $$;

ALTER TABLE catalog.outbox DROP COLUMN event_id, DROP COLUMN application_id, DROP COLUMN shop_id;
ALTER TABLE catalog.products DROP CONSTRAINT products_scoped_sku,
    ADD CONSTRAINT products_sku_key UNIQUE (sku),
    DROP COLUMN application_id, DROP COLUMN shop_id, DROP COLUMN currency;
