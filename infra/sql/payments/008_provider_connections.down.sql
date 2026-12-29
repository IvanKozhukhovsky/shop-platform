DO $$
BEGIN
    IF EXISTS (SELECT FROM payments.connection_revisions) OR EXISTS (SELECT FROM payments.payments WHERE connection_id IS NOT NULL) THEN
        RAISE EXCEPTION 'cannot discard existing routing identities and configuration history';
    END IF;
END $$;
DROP TRIGGER check_connection_binding ON payments.payments;
DROP FUNCTION payments.check_connection_binding();
DROP INDEX payments.payments_provider_reference;
CREATE UNIQUE INDEX payments_provider_reference ON payments.payments(provider_name, transaction_id)
    WHERE transaction_id IS NOT NULL AND transaction_id <> '';
ALTER TABLE payments.payments DROP COLUMN connection_id, DROP COLUMN account_id;
DROP TABLE payments.connections;
DROP TABLE payments.connection_revisions;
