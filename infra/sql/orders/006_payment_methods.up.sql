-- Existing orders used the manual card workflow. payment_method remains the
-- transient instrument token, independent of the chosen payment method.
ALTER TABLE orders.orders
    ADD COLUMN method_id text NOT NULL DEFAULT 'card' CHECK (method_id ~ '^[a-z][a-z0-9_-]{0,63}$'),
    ADD COLUMN capture_mode text NOT NULL DEFAULT 'manual' CHECK (capture_mode IN ('manual','automatic')),
    ADD CONSTRAINT orders_capture_manual CHECK (payment_command <> 'capture' OR capture_mode = 'manual');
