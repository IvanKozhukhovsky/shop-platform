-- Align column name with repository (response_status); older installs used response_code.
DO $$
BEGIN
  IF EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = 'payments'
      AND table_name = 'idempotency_keys'
      AND column_name = 'response_code'
  ) THEN
    ALTER TABLE payments.idempotency_keys RENAME COLUMN response_code TO response_status;
  END IF;
END $$;
