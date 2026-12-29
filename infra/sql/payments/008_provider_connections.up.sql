-- Only the deployment principal may supply the connection manifest. The
-- database stores routing identities and configuration history, never keys.
CREATE TABLE payments.connection_revisions (
    revision bigint PRIMARY KEY CHECK (revision > 0),
    actor uuid NOT NULL CHECK (actor <> '00000000-0000-0000-0000-000000000000'),
    fingerprint bytea NOT NULL,
    routes jsonb NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TRIGGER protect_connection_revisions BEFORE UPDATE OR DELETE OR TRUNCATE ON payments.connection_revisions
    FOR EACH STATEMENT EXECUTE FUNCTION payments.protect_support_audit();
CREATE TABLE payments.connections (
    id uuid PRIMARY KEY CHECK (id <> '00000000-0000-0000-0000-000000000000'),
    application_id uuid NOT NULL,
    shop_id uuid NOT NULL,
    provider_name text NOT NULL,
    account_id text NOT NULL,
    mode text NOT NULL CHECK (mode IN ('test','live')),
    enabled boolean NOT NULL,
    revision bigint NOT NULL REFERENCES payments.connection_revisions(revision),
    UNIQUE (application_id, shop_id, provider_name, mode, account_id),
    UNIQUE (id, application_id, shop_id, provider_name, account_id)
);
ALTER TABLE payments.payments
    ADD COLUMN connection_id uuid,
    ADD COLUMN account_id text,
    ADD CONSTRAINT payment_connection_pair CHECK ((connection_id IS NULL) = (account_id IS NULL)),
    ADD CONSTRAINT payment_connection_fk FOREIGN KEY (connection_id, application_id, shop_id, provider_name, account_id)
    REFERENCES payments.connections (id, application_id, shop_id, provider_name, account_id);
DROP INDEX payments.payments_provider_reference;
CREATE UNIQUE INDEX payments_provider_reference ON payments.payments(provider_name, account_id, transaction_id)
    NULLS NOT DISTINCT WHERE transaction_id IS NOT NULL AND transaction_id <> '';

-- Even a replica running the legacy binary cannot create another unbound
-- charge once the deployment has activated the first connection manifest.
CREATE FUNCTION payments.check_connection_binding() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.connection_id IS NULL AND EXISTS (SELECT FROM payments.connection_revisions) THEN
        RAISE EXCEPTION 'payment requires a provider connection';
    END IF;
    IF TG_OP='UPDATE' AND OLD.connection_id IS NOT NULL AND
       (OLD.connection_id,OLD.account_id) IS DISTINCT FROM (NEW.connection_id,NEW.account_id) THEN
        RAISE EXCEPTION 'payment connection cannot be changed';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER check_connection_binding BEFORE INSERT OR UPDATE OF connection_id, account_id ON payments.payments
    FOR EACH ROW EXECUTE FUNCTION payments.check_connection_binding();
