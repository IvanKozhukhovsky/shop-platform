DO $$
BEGIN
    IF EXISTS (SELECT FROM payments.late_settlements) THEN
        RAISE EXCEPTION 'cannot discard late settlement history';
    END IF;
END $$;
DROP TABLE payments.late_settlements;
