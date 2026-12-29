-- A late debit belongs to a terminal attempt. It must never replace an active
-- attempt or emit a second sale. One durable refund identity per debit.
CREATE TABLE payments.late_settlements (
    payment_id uuid PRIMARY KEY REFERENCES payments.payments(id),
    operation_id uuid NOT NULL UNIQUE DEFAULT gen_random_uuid(),
    state text NOT NULL DEFAULT 'queued' CHECK (state IN ('queued','pending','refunded','review')),
    refund_id text,
    lease_id uuid,
    next_check_at timestamptz NOT NULL DEFAULT now(),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (state NOT IN ('pending','refunded') OR NULLIF(refund_id,'') IS NOT NULL)
);
CREATE INDEX late_settlements_due ON payments.late_settlements(next_check_at)
    WHERE state IN ('queued','pending');
