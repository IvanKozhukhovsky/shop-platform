-- Stock is already deducted at reservation. A confirmation only changes
-- ownership of this deduction, including when it precedes the basket event.
ALTER TABLE inventory.reservation_orders
    DROP CONSTRAINT reservation_orders_outcome_check,
    ADD CONSTRAINT reservation_orders_outcome_check CHECK (
        outcome IN ('reserved','insufficient','released') OR
        (source = 'orders' AND outcome IN ('awaiting_items','committed')));
ALTER TABLE inventory.reservations
    DROP CONSTRAINT reservations_status_check,
    ADD CONSTRAINT reservations_status_check CHECK (
        status IN ('pending','reserved','released','cancelled') OR
        (source = 'orders' AND status = 'committed'));
