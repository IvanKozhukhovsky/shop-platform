-- Keep audit records independent of payment retention. A report may have no
-- target, and an unsuccessful lookup has no referenced payment in this scope.
CREATE TABLE payments.support_audit (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    actor_id uuid NOT NULL CHECK (actor_id <> '00000000-0000-0000-0000-000000000000'),
    application_id uuid NOT NULL CHECK (application_id <> '00000000-0000-0000-0000-000000000000'),
    shop_id uuid NOT NULL CHECK (shop_id <> '00000000-0000-0000-0000-000000000000'),
    payment_id uuid CHECK (payment_id <> '00000000-0000-0000-0000-000000000000'),
    action text NOT NULL CHECK (action IN ('report', 'reconcile', 'redeliver')),
    outcome text NOT NULL CHECK (outcome IN (
        'matched', 'reconciled', 'mismatch', 'unknown', 'unavailable',
        'busy', 'listed', 'queued', 'pending', 'not_found')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX support_audit_scope ON payments.support_audit(application_id, shop_id, created_at DESC);
CREATE INDEX payments_outbox_latest ON payments.outbox(application_id, shop_id, aggregate_id, id DESC);
CREATE INDEX payments_open_operations ON payments.idempotency_keys(payment_id, created_at DESC) WHERE response_status=202;
CREATE INDEX payments_scope_cursor ON payments.payments(application_id, shop_id, id);

CREATE FUNCTION payments.protect_support_audit() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'payments support audit is append-only';
END
$$;
CREATE TRIGGER protect_support_audit BEFORE UPDATE OR DELETE OR TRUNCATE ON payments.support_audit
    FOR EACH STATEMENT EXECUTE FUNCTION payments.protect_support_audit();
