-- The checkout token is transient. Clear it once authorization is known.
ALTER TABLE orders.orders
    ADD COLUMN checkout_key_hash text,
    ADD COLUMN checkout_request_hash text,
    ADD CONSTRAINT orders_checkout_key UNIQUE (user_id, checkout_key_hash),
    ADD COLUMN currency text NOT NULL DEFAULT 'USD' CHECK (currency ~ '^[A-Z]{3}$'),
    ADD COLUMN payment_method text NOT NULL DEFAULT '',
    ADD COLUMN payment_status text NOT NULL DEFAULT '',
    ADD COLUMN client_secret text NOT NULL DEFAULT '',
    ADD COLUMN next_action_url text NOT NULL DEFAULT '',
    ADD COLUMN cancellation_pending boolean NOT NULL DEFAULT false,
    ADD COLUMN cancellation_attempt integer NOT NULL DEFAULT 0,
    ADD COLUMN payment_command text NOT NULL DEFAULT ''
        CHECK (payment_command IN ('', 'authorize', 'capture', 'refund', 'void')),
    ADD COLUMN command_at timestamptz NOT NULL DEFAULT now();

UPDATE orders.orders SET payment_status = CASE status
    WHEN 'confirmed' THEN 'captured'
    WHEN 'pending' THEN 'authorized'
    ELSE ''
END WHERE latest_payment_id IS NOT NULL;

CREATE INDEX idx_orders_due_command ON orders.orders(command_at) WHERE payment_command <> '';
ALTER TABLE orders.outbox ADD COLUMN event_id uuid NOT NULL DEFAULT gen_random_uuid();
CREATE INDEX idx_orders_pending_events ON orders.outbox ((payload->>'order_id'), id)
    WHERE processed_at IS NULL;
