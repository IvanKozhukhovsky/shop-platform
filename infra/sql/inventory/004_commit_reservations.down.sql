-- Fail rather than reclassify paid or not-yet-materialized orders as unpaid.
ALTER TABLE inventory.reservation_orders
    DROP CONSTRAINT reservation_orders_outcome_check,
    ADD CONSTRAINT reservation_orders_outcome_check CHECK (outcome IN ('reserved','insufficient','released'));
ALTER TABLE inventory.reservations
    DROP CONSTRAINT reservations_status_check,
    ADD CONSTRAINT reservations_status_check CHECK (status IN ('pending','reserved','released','cancelled'));
