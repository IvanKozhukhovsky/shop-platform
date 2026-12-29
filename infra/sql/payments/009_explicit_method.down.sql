DO $$
BEGIN
    LOCK TABLE payments.idempotency_keys IN ACCESS EXCLUSIVE MODE;
    IF EXISTS (SELECT FROM payments.idempotency_keys
               WHERE explicit_method AND response_status = 0) THEN
        RAISE EXCEPTION 'cannot change request shape for an unfinished payment';
    END IF;
    ALTER TABLE payments.idempotency_keys DROP COLUMN explicit_method;
END $$;
