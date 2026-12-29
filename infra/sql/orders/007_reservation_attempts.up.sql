ALTER TABLE orders.orders
    ADD COLUMN reservation_expires_at timestamptz,
    ADD COLUMN expiry_check_at timestamptz NOT NULL DEFAULT '-infinity',
    ADD COLUMN attempt_no integer NOT NULL DEFAULT 1 CHECK (attempt_no > 0),
    ADD COLUMN command_tries integer NOT NULL DEFAULT 0 CHECK (command_tries >= 0),
    ADD COLUMN needs_review boolean NOT NULL DEFAULT false,
    ADD CONSTRAINT orders_scoped_id UNIQUE (application_id,shop_id,id);

-- Older records have no reliable reservation timestamp. Do not restart their
-- payment window or assume that a durably recorded command was never sent.
UPDATE orders.orders SET reservation_expires_at=created_at+interval '15 minutes',
    command_tries=CASE WHEN payment_command='' THEN 0 ELSE 1 END
WHERE application_id<>'00000000-0000-0000-0000-000000000000' AND status='pending' AND latest_payment_id IS NOT NULL;

CREATE INDEX orders_due_reservations ON orders.orders (application_id,shop_id,reservation_expires_at,expiry_check_at)
    WHERE status='pending' AND reservation_expires_at IS NOT NULL;
CREATE TABLE orders.payment_attempts (
    application_id uuid NOT NULL,
    shop_id uuid NOT NULL,
    order_id uuid NOT NULL,
    payment_id uuid NOT NULL,
    attempt_no integer NOT NULL CHECK (attempt_no>0),
    method_id text NOT NULL,
    capture_mode text NOT NULL CHECK (capture_mode IN ('manual','automatic')),
    status text NOT NULL,
    payment_version bigint NOT NULL CHECK (payment_version>=0),
    operation_id uuid,
    active boolean NOT NULL,
    create_key text NOT NULL,
    retry_key_hash text,
    request_hash text,
    needs_review boolean NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (application_id,shop_id,payment_id),
    FOREIGN KEY (application_id,shop_id,order_id) REFERENCES orders.orders (application_id,shop_id,id) ON UPDATE CASCADE,
    UNIQUE (application_id,shop_id,order_id,attempt_no),
    UNIQUE (application_id,shop_id,order_id,retry_key_hash),
    CHECK ((retry_key_hash IS NULL) = (request_hash IS NULL))
);
CREATE UNIQUE INDEX orders_one_active_attempt ON orders.payment_attempts (application_id,shop_id,order_id) WHERE active;
CREATE INDEX orders_review_attempts ON orders.payment_attempts (application_id,shop_id,updated_at) WHERE needs_review;

INSERT INTO orders.payment_attempts(application_id,shop_id,order_id,payment_id,attempt_no,method_id,capture_mode,
    status,payment_version,operation_id,active,create_key,needs_review,created_at,updated_at)
SELECT application_id,shop_id,id,latest_payment_id,1,method_id,capture_mode,payment_status,payment_version,
    payment_operation_id,status='pending' AND payment_status NOT IN ('failed','voided','refunded'),
    'payments.authorize:'||id::text,false,created_at,updated_at
FROM orders.orders WHERE latest_payment_id IS NOT NULL AND application_id<>'00000000-0000-0000-0000-000000000000';
