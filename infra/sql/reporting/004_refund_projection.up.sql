-- The original gross total remains immutable. Monotone refund snapshots
-- let a later order event cover an earlier, missed financial notification.
ALTER TABLE reporting.order_states
    ADD COLUMN payment_id uuid,
    ADD COLUMN payment_version bigint NOT NULL DEFAULT 0 CHECK (payment_version >= 0),
    ADD COLUMN refunded_amount_minor bigint NOT NULL DEFAULT 0,
    ADD CONSTRAINT reporting_refund_balance CHECK (
        refunded_amount_minor >= 0 AND refunded_amount_minor <= COALESCE(total_cents,0));
