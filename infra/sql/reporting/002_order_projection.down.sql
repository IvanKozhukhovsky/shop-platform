-- The previous schema cannot represent balances in other currencies.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM reporting.orders_by_status WHERE currency <> 'USD')
       OR EXISTS (SELECT 1 FROM reporting.daily_sales WHERE currency <> 'USD') THEN
        RAISE EXCEPTION 'Cannot downgrade reporting while non-USD balances exist';
    END IF;
END $$;

DROP TABLE reporting.order_states;
ALTER TABLE reporting.daily_sales DROP COLUMN currency, ADD PRIMARY KEY (date);
ALTER TABLE reporting.orders_by_status DROP COLUMN currency, ADD PRIMARY KEY (status);
