DROP INDEX orders.idx_orders_pending_events;
ALTER TABLE orders.outbox DROP COLUMN event_id;
DROP INDEX orders.idx_orders_due_command;
ALTER TABLE orders.orders
    DROP CONSTRAINT orders_checkout_key,
    DROP COLUMN checkout_key_hash,
    DROP COLUMN checkout_request_hash,
    DROP COLUMN currency,
    DROP COLUMN payment_method,
    DROP COLUMN payment_status,
    DROP COLUMN client_secret,
    DROP COLUMN next_action_url,
    DROP COLUMN cancellation_pending,
    DROP COLUMN cancellation_attempt,
    DROP COLUMN payment_command,
    DROP COLUMN command_at;
