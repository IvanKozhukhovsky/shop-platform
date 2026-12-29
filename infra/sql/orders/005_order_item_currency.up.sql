-- The currency belongs to the price accepted at checkout, not to the current catalog offer.
ALTER TABLE orders.order_items ADD COLUMN currency text;
UPDATE orders.order_items i SET currency = o.currency FROM orders.orders o WHERE i.order_id = o.id;
ALTER TABLE orders.orders ADD CONSTRAINT orders_id_currency UNIQUE (id, currency);
ALTER TABLE orders.order_items
    ALTER COLUMN currency SET NOT NULL,
    DROP CONSTRAINT order_items_order_id_fkey,
    ADD CONSTRAINT order_items_currency_fk FOREIGN KEY (order_id, currency)
        REFERENCES orders.orders (id, currency) ON DELETE CASCADE;
