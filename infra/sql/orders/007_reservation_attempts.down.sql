DO $rollback$
BEGIN
    LOCK TABLE orders.orders, orders.payment_attempts IN ACCESS EXCLUSIVE MODE;
    IF EXISTS (SELECT FROM orders.orders WHERE attempt_no > 1 OR needs_review
        OR (status='pending' AND reservation_expires_at IS NOT NULL)) THEN
        RAISE EXCEPTION 'cannot remove reservation recovery or payment attempt history';
    END IF;
END
$rollback$;
DROP TABLE orders.payment_attempts;
ALTER TABLE orders.orders DROP CONSTRAINT orders_scoped_id, DROP COLUMN reservation_expires_at,
    DROP COLUMN expiry_check_at, DROP COLUMN attempt_no, DROP COLUMN command_tries, DROP COLUMN needs_review;
