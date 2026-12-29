-- Stop v1 writers and drain the outbox. Pass the verified currency of the
-- original catalog explicitly. No amount is converted by this transaction.
CREATE TEMP TABLE catalog_adoption ON COMMIT DROP AS
SELECT :'application_id'::uuid AS app, :'shop_id'::uuid AS shop, :'currency'::text AS code;

DO $adopt$
DECLARE
    zero constant uuid := '00000000-0000-0000-0000-000000000000';
    target catalog_adoption%ROWTYPE;
    product_count bigint;
    event_count bigint;
    updated bigint;
BEGIN
    SELECT * INTO STRICT target FROM catalog_adoption;
    IF target.app = zero OR target.shop = zero OR target.app IS NULL OR target.shop IS NULL
       OR COALESCE(target.code,'') !~ '^[A-Z]{3}$' THEN
        RAISE EXCEPTION 'explicit application, shop and currency required';
    END IF;
    LOCK TABLE catalog.products, catalog.outbox IN ACCESS EXCLUSIVE MODE;
    IF EXISTS (SELECT FROM catalog.products WHERE application_id <> zero OR shop_id <> zero OR currency <> '')
       OR EXISTS (SELECT FROM catalog.outbox WHERE application_id <> zero OR shop_id <> zero OR processed_at IS NULL) THEN
        RAISE EXCEPTION 'already scoped catalog or pending events';
    END IF;
    SELECT count(*) INTO product_count FROM catalog.products;
    SELECT count(*) INTO event_count FROM catalog.outbox;
    UPDATE catalog.products SET application_id=target.app, shop_id=target.shop, currency=target.code;
    GET DIAGNOSTICS updated = ROW_COUNT;
    IF updated <> product_count THEN
        RAISE EXCEPTION 'incomplete product migration';
    END IF;
    UPDATE catalog.outbox SET application_id=target.app, shop_id=target.shop,
        payload=payload || jsonb_build_object('application_id',target.app,'shop_id',target.shop,'currency',target.code);
    GET DIAGNOSTICS updated = ROW_COUNT;
    IF updated <> event_count
       OR EXISTS (SELECT FROM catalog.products WHERE application_id <> target.app OR shop_id <> target.shop OR currency <> target.code)
       OR EXISTS (SELECT FROM catalog.outbox WHERE application_id <> target.app OR shop_id <> target.shop OR processed_at IS NULL) THEN
        RAISE EXCEPTION 'incomplete catalog migration';
    END IF;
END
$adopt$;
