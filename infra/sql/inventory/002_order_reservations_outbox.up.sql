-- A manual reference and an Orders ID may be identical. Never reuse a
-- decision or a reservation across these two independent namespaces.
CREATE TABLE inventory.reservation_orders (
    order_id UUID NOT NULL,
    source TEXT NOT NULL CHECK (source IN ('orders', 'manual')),
    PRIMARY KEY (order_id, source),
    items JSONB NOT NULL,
    outcome TEXT NOT NULL CHECK (outcome IN ('reserved', 'insufficient', 'released'))
);

-- Legacy rows have no reliable source. Protect them against manual release.
ALTER TABLE inventory.reservations ADD COLUMN source TEXT NOT NULL DEFAULT 'orders';
INSERT INTO inventory.reservation_orders (order_id, source, items, outcome)
SELECT order_id, 'orders',
       jsonb_agg(jsonb_build_object('product_id', product_id, 'qty', qty) ORDER BY product_id),
       CASE WHEN bool_or(active) THEN 'reserved' ELSE 'released' END
FROM (
    SELECT order_id, product_id, sum(qty) AS qty, bool_or(status = 'reserved') AS active
    FROM inventory.reservations GROUP BY order_id, product_id
) AS items
GROUP BY order_id;

ALTER TABLE inventory.reservations ADD CONSTRAINT reservation_source_fk
    FOREIGN KEY (order_id, source) REFERENCES inventory.reservation_orders (order_id, source);

ALTER TABLE inventory.idempotency_keys ADD COLUMN request_hash TEXT;

CREATE TABLE inventory.outbox (
    id BIGSERIAL PRIMARY KEY,
    aggregate_id UUID NOT NULL,
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processed_at TIMESTAMPTZ
);
CREATE INDEX idx_inventory_outbox_pending ON inventory.outbox(aggregate_id, id) WHERE processed_at IS NULL;
CREATE INDEX idx_inventory_outbox_order ON inventory.outbox(id) WHERE processed_at IS NULL;
