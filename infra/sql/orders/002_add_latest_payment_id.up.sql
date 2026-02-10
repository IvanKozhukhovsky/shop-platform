-- Add latest_payment_id for orders (used for capture/refund by payment_id)
ALTER TABLE orders.orders
ADD COLUMN IF NOT EXISTS latest_payment_id UUID;

COMMENT ON COLUMN orders.orders.latest_payment_id IS 'Payment ID from last authorize; used for capture/refund';
