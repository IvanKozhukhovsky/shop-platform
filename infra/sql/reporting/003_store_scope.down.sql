DO $$
BEGIN
    IF EXISTS (SELECT FROM reporting.order_states WHERE application_id <> '00000000-0000-0000-0000-000000000000')
       OR EXISTS (SELECT FROM reporting.processed_events WHERE application_id <> '00000000-0000-0000-0000-000000000000')
       OR EXISTS (SELECT FROM reporting.daily_sales WHERE application_id <> '00000000-0000-0000-0000-000000000000')
       OR EXISTS (SELECT FROM reporting.orders_by_status WHERE application_id <> '00000000-0000-0000-0000-000000000000') THEN
        RAISE EXCEPTION 'cannot merge scoped reports into legacy data';
    END IF;
END
$$;
ALTER TABLE reporting.order_states DROP COLUMN application_id, DROP COLUMN shop_id;
ALTER TABLE reporting.processed_events DROP COLUMN application_id, DROP COLUMN shop_id, ADD PRIMARY KEY (event_id);
ALTER TABLE reporting.orders_by_status DROP COLUMN application_id, DROP COLUMN shop_id, ADD PRIMARY KEY (currency, status);
ALTER TABLE reporting.daily_sales DROP COLUMN application_id, DROP COLUMN shop_id, ADD PRIMARY KEY (currency, date);
