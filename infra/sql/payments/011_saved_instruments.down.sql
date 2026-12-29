-- A downgrade must never re-enable a revoked token or lose a pending detach.
DO $$
BEGIN
    IF EXISTS(SELECT FROM payments.instrument_customers) THEN
        RAISE EXCEPTION 'cannot drop the instrument ledger after first use';
    END IF;
END
$$;
DROP TABLE payments.payment_instruments, payments.saved_instruments, payments.instrument_customers;
