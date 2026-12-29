-- The payment row is the serialization point. The ledger outlives a provider
-- timeout and keeps the exact amount and form to replay under the same key.
CREATE TABLE payments.refunds (
    operation_id uuid PRIMARY KEY REFERENCES payments.idempotency_keys(operation_id),
    payment_id uuid NOT NULL REFERENCES payments.payments(id),
    connection_id uuid REFERENCES payments.connections(id),
    charge_reference text,
    provider_ref text,
    currency text NOT NULL,
    amount_minor bigint NOT NULL CHECK (amount_minor > 0),
    explicit_amount boolean NOT NULL,
    state text NOT NULL CHECK (state IN ('processing','pending','succeeded','declined')),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (connection_id,provider_ref)
);
CREATE INDEX refunds_payment ON payments.refunds(payment_id,created_at DESC);
CREATE UNIQUE INDEX refunds_open ON payments.refunds(payment_id) WHERE state IN ('processing','pending');

-- Before this migration only full refunds were possible. A previous decline
-- has no trustworthy reference after a subsequent refund. Never reuse it.
INSERT INTO payments.refunds(operation_id,payment_id,connection_id,charge_reference,provider_ref,currency,
    amount_minor,explicit_amount,state,created_at,updated_at)
SELECT k.operation_id,p.id,p.connection_id,p.transaction_id,
    CASE WHEN p.last_operation_id=k.operation_id AND k.response_status IN (200,202) THEN p.refund_id END,
    p.currency,p.amount_cents,false,
    CASE k.response_status WHEN 0 THEN 'processing' WHEN 202 THEN 'pending'
                           WHEN 200 THEN 'succeeded' WHEN 402 THEN 'declined' END,
    k.created_at,p.updated_at
FROM payments.payments p JOIN payments.idempotency_keys k
  ON (p.id,p.application_id,p.shop_id)=(k.payment_id,k.application_id,k.shop_id)
WHERE k.operation='refund' AND p.external_order_id IS NOT NULL AND k.response_status IN (0,200,202,402)
  -- Imported v1 keys have a flat response. An old 202 may already be
  -- settled and the adopted snapshot is authoritative for these charges.
  AND (k.response_status=0 OR k.response_body ? 'data');
