DO $rollback$
BEGIN
    LOCK TABLE reporting.order_states IN ACCESS EXCLUSIVE MODE;
    IF EXISTS (SELECT FROM reporting.order_states WHERE status='confirmed' AND refunded_amount_minor>0) THEN
        RAISE EXCEPTION 'cannot drop the refund ledger for net sales';
    END IF;
END
$rollback$;
ALTER TABLE reporting.order_states DROP COLUMN payment_id, DROP COLUMN payment_version,
    DROP COLUMN refunded_amount_minor;
