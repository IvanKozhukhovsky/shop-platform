-- Run against the shared legacy database after stopping all checkout writers.
-- See README.md for the supported schema versions and the psql invocation.
-- Only report categories. Never output identifiers, payloads, keys or amounts.
DO $preflight$
DECLARE
    blockers text[] := '{}';
BEGIN
    IF EXISTS (SELECT FROM orders.orders WHERE status = 'pending') THEN
        blockers := array_append(blockers, 'orders.pending');
    END IF;

    IF EXISTS (SELECT FROM payments.payments WHERE status IN ('pending', 'authorized'))
       OR EXISTS (SELECT FROM payments.idempotency_keys WHERE response_status = 0) THEN
        blockers := array_append(blockers, 'payments.unsettled');
    END IF;

    IF EXISTS (SELECT FROM orders.outbox WHERE processed_at IS NULL) THEN
        blockers := array_append(blockers, 'orders.outbox');
    END IF;
    IF EXISTS (SELECT FROM payments.outbox WHERE processed_at IS NULL) THEN
        blockers := array_append(blockers, 'payments.outbox');
    END IF;

    -- 005 installs this uniqueness constraint. Check it before changing any schema.
    IF EXISTS (
        SELECT FROM payments.payments
        WHERE transaction_id IS NOT NULL AND transaction_id <> ''
        GROUP BY provider_name, transaction_id HAVING count(*) > 1
    ) THEN
        blockers := array_append(blockers, 'payments.duplicate_reference');
    END IF;

    -- Each confirmed legacy order must match exactly one settled charge.
    -- The reverse check also catches an orphan charge after a lost HTTP response.
    IF EXISTS (
        SELECT FROM orders.orders o
        LEFT JOIN payments.payments p ON p.id = o.latest_payment_id
        WHERE o.status = 'confirmed'
          AND (p.id IS NULL OR p.status <> 'captured' OR p.order_id <> o.id
               OR p.amount_cents <> o.total_cents OR p.currency <> 'USD')
    ) OR EXISTS (
        SELECT FROM payments.payments p
        LEFT JOIN orders.orders o ON o.id = p.order_id
        WHERE p.status = 'captured'
          AND (o.id IS NULL OR o.status <> 'confirmed' OR o.latest_payment_id IS DISTINCT FROM p.id)
    ) THEN
        blockers := array_append(blockers, 'payments.order_mismatch');
    END IF;

    -- Inventory 001 has no source column. Unmatched manual or duplicate
    -- reservations cannot safely be carried over as order-managed stock.
    IF EXISTS (SELECT FROM inventory.reservations WHERE status = 'pending')
       OR EXISTS (
        WITH expected AS (
            SELECT i.order_id, i.product_id, i.qty
            FROM orders.order_items i JOIN orders.orders o ON o.id = i.order_id
            WHERE o.status = 'confirmed'
        ), held AS (
            SELECT order_id, product_id, sum(qty) AS qty
            FROM inventory.reservations WHERE status = 'reserved'
            GROUP BY order_id, product_id
        )
        SELECT FROM expected FULL JOIN held USING (order_id, product_id)
        WHERE expected.qty IS DISTINCT FROM held.qty
    ) THEN
        blockers := array_append(blockers, 'inventory.unreconciled');
    END IF;

    IF cardinality(blockers) > 0 THEN
        RAISE EXCEPTION 'checkout upgrade blocked: %', array_to_string(blockers, ', ');
    END IF;
END
$preflight$;
