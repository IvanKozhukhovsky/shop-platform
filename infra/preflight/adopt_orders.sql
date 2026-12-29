-- Use psql -X -v ON_ERROR_STOP=1 --single-transaction -v application_id=... -v shop_id=...
-- Stop writers and reconcile with Payments before adopting the same pair on both sides.
CREATE TEMP TABLE orders_adoption ON COMMIT DROP AS
SELECT :'application_id'::uuid AS app, :'shop_id'::uuid AS shop;

DO $adopt$
DECLARE
    zero constant uuid := '00000000-0000-0000-0000-000000000000';
    target orders_adoption%ROWTYPE;
    order_count bigint;
    event_count bigint;
    updated bigint;
BEGIN
    SELECT * INTO STRICT target FROM orders_adoption;
    IF target.app = zero OR target.shop = zero OR target.app IS NULL OR target.shop IS NULL THEN
        RAISE EXCEPTION 'both nonzero scope identifiers are required';
    END IF;
    LOCK TABLE orders.orders, orders.outbox IN ACCESS EXCLUSIVE MODE;
    IF EXISTS (SELECT FROM orders.orders WHERE application_id <> zero OR shop_id <> zero)
       OR EXISTS (SELECT FROM orders.outbox WHERE application_id <> zero OR shop_id <> zero)
       OR EXISTS (SELECT FROM orders.payment_inbox) THEN
        RAISE EXCEPTION 'orders already scoped';
    END IF;
    IF EXISTS (SELECT FROM orders.orders WHERE status NOT IN ('confirmed','cancelled','failed')
               OR cancellation_pending OR payment_command <> '' OR payment_method <> ''
               OR client_secret <> '' OR next_action_url <> '' OR currency <> 'USD' OR total_cents <= 0
               OR (status = 'confirmed' AND (latest_payment_id IS NULL OR payment_status <> 'captured'))
               OR (status <> 'confirmed' AND latest_payment_id IS NOT NULL
                   AND payment_status NOT IN ('refunded','voided','failed')))
       OR EXISTS (SELECT FROM orders.outbox e LEFT JOIN orders.orders o ON e.payload->>'order_id' = o.id::text
                  WHERE e.processed_at IS NULL OR o.id IS NULL) THEN
        RAISE EXCEPTION 'unresolved or inconsistent v1 checkout';
    END IF;
    SELECT count(*) INTO order_count FROM orders.orders;
    SELECT count(*) INTO event_count FROM orders.outbox;
    UPDATE orders.orders SET application_id=target.app, shop_id=target.shop,
        payment_version=CASE WHEN latest_payment_id IS NULL THEN 0 ELSE 1 END;
    GET DIAGNOSTICS updated = ROW_COUNT;
    IF updated <> order_count THEN
        RAISE EXCEPTION 'incomplete order migration';
    END IF;
    UPDATE orders.outbox SET application_id=target.app, shop_id=target.shop,
        payload=payload || jsonb_build_object('application_id',target.app,'shop_id',target.shop);
    GET DIAGNOSTICS updated = ROW_COUNT;
    IF updated <> event_count
       OR EXISTS (SELECT FROM orders.orders WHERE application_id <> target.app OR shop_id <> target.shop)
       OR EXISTS (SELECT FROM orders.outbox WHERE application_id <> target.app OR shop_id <> target.shop) THEN
        RAISE EXCEPTION 'incomplete order or outbox migration';
    END IF;
END
$adopt$;
