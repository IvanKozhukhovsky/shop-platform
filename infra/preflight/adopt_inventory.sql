-- psql -X -v ON_ERROR_STOP=1 --single-transaction -v application_id=... -v shop_id=...
-- Stop writers, drain the outbox, and verify that ALL historical quantities
-- and reservations belong to this single pair. Split mixed stock manually.
CREATE TEMP TABLE inventory_adoption ON COMMIT DROP AS
SELECT :'application_id'::uuid AS app, :'shop_id'::uuid AS shop;

DO $adopt$
DECLARE
    zero constant uuid := '00000000-0000-0000-0000-000000000000';
    target inventory_adoption%ROWTYPE;
BEGIN
    SELECT * INTO STRICT target FROM inventory_adoption;
    IF target.app IS NULL OR target.shop IS NULL OR target.app = zero OR target.shop = zero THEN
        RAISE EXCEPTION 'both nonzero scope identifiers are required';
    END IF;
    LOCK TABLE inventory.stocks, inventory.reservation_orders, inventory.reservations,
        inventory.idempotency_keys, inventory.outbox IN ACCESS EXCLUSIVE MODE;
    IF EXISTS (SELECT FROM inventory.stocks WHERE application_id <> zero)
       OR EXISTS (SELECT FROM inventory.reservation_orders WHERE application_id <> zero)
       OR EXISTS (SELECT FROM inventory.reservations WHERE application_id <> zero)
       OR EXISTS (SELECT FROM inventory.idempotency_keys WHERE application_id <> zero OR status = 'processing')
       OR EXISTS (SELECT FROM inventory.outbox WHERE application_id <> zero OR processed_at IS NULL) THEN
        RAISE EXCEPTION 'inventory already scoped or pending operations';
    END IF;
    IF EXISTS (
        SELECT FROM inventory.outbox
        WHERE jsonb_typeof(payload->'data') IS DISTINCT FROM 'object'
           OR ((payload->'data') ?| ARRAY['application_id','shop_id'] AND
                (payload #>> '{data,application_id}' IS DISTINCT FROM target.app::text OR
                 payload #>> '{data,shop_id}' IS DISTINCT FROM target.shop::text))
    ) THEN
        RAISE EXCEPTION 'ambiguous or mixed inventory history';
    END IF;

    SET CONSTRAINTS inventory.reservation_stock_fk, inventory.reservation_source_fk DEFERRED;
    UPDATE inventory.stocks SET application_id=target.app, shop_id=target.shop;
    UPDATE inventory.reservation_orders SET application_id=target.app, shop_id=target.shop;
    UPDATE inventory.reservations SET application_id=target.app, shop_id=target.shop;
    UPDATE inventory.idempotency_keys SET application_id=target.app, shop_id=target.shop;
    UPDATE inventory.outbox SET application_id=target.app, shop_id=target.shop,
        payload=jsonb_set(payload,'{data}',(payload->'data') ||
            jsonb_build_object('application_id',target.app,'shop_id',target.shop));
    SET CONSTRAINTS inventory.reservation_stock_fk, inventory.reservation_source_fk IMMEDIATE;
    IF EXISTS (SELECT FROM inventory.stocks WHERE application_id <> target.app OR shop_id <> target.shop)
       OR EXISTS (SELECT FROM inventory.reservation_orders WHERE application_id <> target.app OR shop_id <> target.shop)
       OR EXISTS (SELECT FROM inventory.reservations WHERE application_id <> target.app OR shop_id <> target.shop)
       OR EXISTS (SELECT FROM inventory.idempotency_keys WHERE application_id <> target.app OR shop_id <> target.shop)
       OR EXISTS (SELECT FROM inventory.outbox WHERE application_id <> target.app OR shop_id <> target.shop) THEN
        RAISE EXCEPTION 'incomplete inventory migration';
    END IF;
END
$adopt$;
