-- Never silently erase operator history on a software rollback.
DO $$
BEGIN
    LOCK TABLE payments.support_audit IN ACCESS EXCLUSIVE MODE;
    IF EXISTS (SELECT FROM payments.support_audit) THEN
        RAISE EXCEPTION 'retained support audit prevents downgrade';
    END IF;
    DROP TABLE payments.support_audit;
    DROP FUNCTION payments.protect_support_audit();
    DROP INDEX payments.payments_outbox_latest;
    DROP INDEX payments.payments_open_operations;
    DROP INDEX payments.payments_scope_cursor;
END
$$;
