-- Keep the original basket and accounting currency immutable. Only settled
-- refunds reduce net revenue. A pending operation reserves its own amount.
ALTER TABLE orders.orders
    ADD COLUMN refunded_amount_minor integer NOT NULL DEFAULT 0,
    ADD COLUMN pending_refund_amount_minor integer NOT NULL DEFAULT 0,
    ADD COLUMN pending_refund_owned boolean NOT NULL DEFAULT false,
    ADD COLUMN sale_confirmed_at timestamptz,
    ADD CONSTRAINT orders_refund_balance CHECK (
        refunded_amount_minor BETWEEN 0 AND total_cents AND
        pending_refund_amount_minor BETWEEN 0 AND total_cents - refunded_amount_minor AND
        (NOT pending_refund_owned OR pending_refund_amount_minor > 0));

-- Previous refunds covered the entire payment. Recover the original day
-- of sale in one pass, including historic orders awaiting scope adoption.
WITH history AS (
    SELECT src.id, min(e.created_at) AS confirmed_at
    FROM orders.orders src
    LEFT JOIN orders.outbox e ON e.application_id=src.application_id AND e.shop_id=src.shop_id
        AND e.event_type='order.confirmed' AND e.payload->>'order_id'=src.id::text
    WHERE src.status='confirmed' OR src.payment_status IN ('refunded','refund_pending')
    GROUP BY src.id
)
UPDATE orders.orders o SET
    refunded_amount_minor = CASE WHEN payment_status='refunded' THEN total_cents ELSE 0 END,
    pending_refund_amount_minor = CASE WHEN payment_status='refund_pending'
        AND application_id<>'00000000-0000-0000-0000-000000000000' THEN total_cents ELSE 0 END,
    pending_refund_owned = payment_status='refund_pending' AND cancellation_pending
        AND application_id<>'00000000-0000-0000-0000-000000000000',
    sale_confirmed_at = CASE WHEN status='confirmed' THEN COALESCE(history.confirmed_at,o.updated_at) END
FROM history WHERE history.id=o.id;

CREATE INDEX orders_due_refund_queries ON orders.orders(application_id,shop_id,expiry_check_at)
    WHERE status='confirmed' AND pending_refund_amount_minor > 0;
