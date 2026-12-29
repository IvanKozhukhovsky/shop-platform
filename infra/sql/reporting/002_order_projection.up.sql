-- Before this migration Orders always charged USD. Keep the historical balances.
ALTER TABLE reporting.daily_sales
    ADD COLUMN currency TEXT NOT NULL DEFAULT 'USD' CHECK (currency ~ '^[A-Z]{3}$'),
    DROP CONSTRAINT daily_sales_pkey,
    ADD PRIMARY KEY (currency, date);
ALTER TABLE reporting.orders_by_status
    ADD COLUMN currency TEXT NOT NULL DEFAULT 'USD' CHECK (currency ~ '^[A-Z]{3}$'),
    DROP CONSTRAINT orders_by_status_pkey,
    ADD PRIMARY KEY (currency, status);

CREATE TABLE reporting.order_states (
    order_id UUID PRIMARY KEY,
    status TEXT NOT NULL CHECK (status IN ('pending', 'confirmed', 'cancelled', 'failed')),
    currency TEXT NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    total_cents BIGINT CHECK (total_cents >= 0),
    sale_date DATE,
    CHECK ((status = 'confirmed') = (sale_date IS NOT NULL))
);

-- The old inbox kept event metadata, but no amounts. Preserve known states
-- across upgrades. The next full snapshot supplies the missing order total.
INSERT INTO reporting.order_states (order_id, status, currency, sale_date)
SELECT DISTINCT ON (aggregate_id) aggregate_id::uuid,
    CASE event_type WHEN 'order.created' THEN 'pending' ELSE split_part(event_type, '.', 2) END,
    'USD', CASE WHEN event_type = 'order.confirmed' THEN (occurred_at AT TIME ZONE 'UTC')::date END
FROM reporting.processed_events
WHERE event_type IN ('order.created', 'order.confirmed', 'order.cancelled', 'order.failed')
  AND aggregate_id ~* '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'
ORDER BY aggregate_id, occurred_at DESC, processed_at DESC;
