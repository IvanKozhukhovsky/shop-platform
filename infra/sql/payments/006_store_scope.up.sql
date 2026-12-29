-- The zero pair is reserved for the isolated v1 deployment. Assigning a real
-- tenant is an explicit, offline step (infra/preflight/adopt_payments.sql).
ALTER TABLE payments.payments
    ALTER COLUMN amount_cents TYPE bigint,
    ADD COLUMN application_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD COLUMN shop_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD COLUMN external_order_id text,
    ADD COLUMN method_id text NOT NULL DEFAULT 'card',
    ADD COLUMN capture_mode text NOT NULL DEFAULT 'manual',
    ADD COLUMN payment_version bigint NOT NULL DEFAULT 0,
    ADD COLUMN last_operation_id uuid,
    ADD CONSTRAINT payment_scope CHECK (
        (application_id = '00000000-0000-0000-0000-000000000000' AND shop_id = '00000000-0000-0000-0000-000000000000' AND external_order_id IS NULL) OR
        (application_id <> '00000000-0000-0000-0000-000000000000' AND shop_id <> '00000000-0000-0000-0000-000000000000' AND
         external_order_id IS NOT NULL AND length(external_order_id) BETWEEN 1 AND 128));
-- A failed or voided attempt may be replaced. A refunded purchase needs a new order.
CREATE UNIQUE INDEX payments_active_order ON payments.payments(application_id,shop_id,external_order_id)
    WHERE external_order_id IS NOT NULL AND status NOT IN ('failed','voided');

ALTER TABLE payments.idempotency_keys
    ADD COLUMN application_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD COLUMN shop_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    DROP CONSTRAINT idempotency_keys_pkey,
    ADD PRIMARY KEY (application_id,shop_id,key),
    ADD UNIQUE(operation_id);
ALTER TABLE payments.outbox
    ADD COLUMN application_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD COLUMN shop_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000';
