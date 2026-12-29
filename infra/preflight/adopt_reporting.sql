-- Stop consumers, reconcile the v1 projection with Orders and choose the same pair.
-- Run with psql -X -v ON_ERROR_STOP=1 --single-transaction -v application_id=... -v shop_id=...
CREATE TEMP TABLE reporting_adoption ON COMMIT DROP AS
SELECT :'application_id'::uuid AS app, :'shop_id'::uuid AS shop;

DO $adopt$
DECLARE
    zero constant uuid := '00000000-0000-0000-0000-000000000000';
    target reporting_adoption%ROWTYPE;
BEGIN
    SELECT * INTO STRICT target FROM reporting_adoption;
    IF target.app = zero OR target.shop = zero OR target.app IS NULL OR target.shop IS NULL THEN
        RAISE EXCEPTION 'both nonzero scope identifiers are required';
    END IF;
    LOCK TABLE reporting.order_states, reporting.processed_events, reporting.daily_sales,
        reporting.orders_by_status IN ACCESS EXCLUSIVE MODE;
    IF EXISTS (SELECT FROM reporting.order_states WHERE application_id <> zero)
       OR EXISTS (SELECT FROM reporting.processed_events WHERE application_id <> zero)
       OR EXISTS (SELECT FROM reporting.daily_sales WHERE application_id <> zero)
       OR EXISTS (SELECT FROM reporting.orders_by_status WHERE application_id <> zero) THEN
        RAISE EXCEPTION 'reporting already scoped';
    END IF;
    IF EXISTS (SELECT FROM reporting.order_states WHERE status = 'pending' OR total_cents IS NULL) THEN
        RAISE EXCEPTION 'reconcile unresolved or incomplete order snapshots before adoption';
    END IF;
    UPDATE reporting.order_states SET application_id=target.app, shop_id=target.shop;
    UPDATE reporting.processed_events SET application_id=target.app, shop_id=target.shop;
    UPDATE reporting.daily_sales SET application_id=target.app, shop_id=target.shop;
    UPDATE reporting.orders_by_status SET application_id=target.app, shop_id=target.shop;
END
$adopt$;
