ALTER TABLE orders.order_items
    DROP CONSTRAINT order_items_currency_fk,
    DROP COLUMN currency,
    ADD CONSTRAINT order_items_order_id_fkey FOREIGN KEY (order_id)
        REFERENCES orders.orders (id) ON DELETE CASCADE;
ALTER TABLE orders.orders DROP CONSTRAINT orders_id_currency;
