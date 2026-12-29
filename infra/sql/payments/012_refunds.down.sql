DO $$
BEGIN
    LOCK TABLE payments.refunds IN ACCESS EXCLUSIVE MODE;
    IF EXISTS (SELECT FROM payments.refunds WHERE explicit_amount) THEN
        RAISE EXCEPTION 'cannot remove amount-specific refund history';
    END IF;
END $$;
DROP TABLE payments.refunds;
