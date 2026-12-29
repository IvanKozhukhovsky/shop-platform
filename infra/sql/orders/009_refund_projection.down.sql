DO $rollback$
BEGIN
    LOCK TABLE orders.orders IN ACCESS EXCLUSIVE MODE;
    IF EXISTS (SELECT FROM orders.orders WHERE pending_refund_amount_minor>0 OR
        (refunded_amount_minor>0 AND (refunded_amount_minor<>total_cents OR status<>'cancelled')))
       OR EXISTS (SELECT FROM orders.outbox WHERE event_type IN ('order.partially_refunded','order.refunded')
           AND processed_at IS NULL) THEN
        RAISE EXCEPTION 'cannot remove live refund balances or pending events';
    END IF;
END
$rollback$;
ALTER TABLE orders.orders DROP COLUMN refunded_amount_minor, DROP COLUMN pending_refund_amount_minor,
    DROP COLUMN pending_refund_owned, DROP COLUMN sale_confirmed_at;
