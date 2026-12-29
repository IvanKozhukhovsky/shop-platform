DO $rollback$
BEGIN
    LOCK TABLE orders.orders IN ACCESS EXCLUSIVE MODE;
    IF EXISTS (SELECT FROM orders.orders WHERE method_id <> 'card' OR capture_mode <> 'manual') THEN
        RAISE EXCEPTION 'cannot downgrade non-legacy payment methods';
    END IF;
END
$rollback$;
ALTER TABLE orders.orders DROP COLUMN method_id, DROP COLUMN capture_mode;
