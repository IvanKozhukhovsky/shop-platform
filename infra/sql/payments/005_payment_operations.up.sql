ALTER TABLE payments.payments DROP CONSTRAINT payments_status_check;
ALTER TABLE payments.payments
    ADD CONSTRAINT payments_status_check CHECK (status IN
        ('pending', 'authorized', 'captured', 'failed', 'voided', 'refunded', 'requires_action', 'processing', 'refund_pending')),
    ADD COLUMN refund_id TEXT,
    ADD COLUMN refund_key_hash TEXT,
    ADD COLUMN next_check_at TIMESTAMPTZ;
CREATE UNIQUE INDEX payments_provider_reference ON payments.payments(provider_name, transaction_id)
    WHERE transaction_id IS NOT NULL AND transaction_id <> '';
CREATE INDEX payments_next_check ON payments.payments(next_check_at) WHERE next_check_at IS NOT NULL;

-- response_status=0 reserves a durable operation before the network call.
ALTER TABLE payments.idempotency_keys
    ADD COLUMN payment_id UUID,
    ADD COLUMN operation TEXT,
    ADD COLUMN request_hash TEXT,
    ADD COLUMN operation_id UUID NOT NULL DEFAULT gen_random_uuid(),
    ADD COLUMN lease_id UUID,
    ADD COLUMN retry_at TIMESTAMPTZ;
CREATE UNIQUE INDEX payments_one_inflight ON payments.idempotency_keys(payment_id) WHERE response_status=0;
CREATE INDEX payments_challenge ON payments.idempotency_keys(payment_id) WHERE operation='authorize' AND response_status=202;
CREATE INDEX payments_retry ON payments.idempotency_keys(retry_at) WHERE response_status=0;

ALTER TABLE payments.outbox ADD COLUMN event_id UUID NOT NULL DEFAULT gen_random_uuid();
CREATE UNIQUE INDEX payments_outbox_event_id ON payments.outbox(event_id);
