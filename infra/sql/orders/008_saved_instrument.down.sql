DO $$
BEGIN
    LOCK TABLE orders.orders IN ACCESS EXCLUSIVE MODE;
    IF EXISTS (SELECT 1 FROM orders.orders WHERE saved_instrument_id IS NOT NULL) THEN
        RAISE EXCEPTION 'Drain pending saved card authorizations before rollback';
    END IF;
    ALTER TABLE orders.orders DROP COLUMN saved_instrument_id;
END $$;
