-- Adds constraints without scanning existing rows (NOT VALID).
-- New and updated rows are checked from now on.

ALTER TABLE payments
    ADD CONSTRAINT payments_amount_positive
        CHECK (amount > 0) NOT VALID,
    ADD CONSTRAINT payments_status_valid
        CHECK (status IN ('PENDING', 'SUCCEEDED', 'FAILED')) NOT VALID,
    ADD CONSTRAINT payments_currency_format
        CHECK (currency ~ '^[A-Z]{3}$') NOT VALID;

ALTER TABLE payment_ledger
    ADD CONSTRAINT payment_ledger_payment_id_fkey
        FOREIGN KEY (payment_id) REFERENCES payments (id)
        ON DELETE RESTRICT NOT VALID;

CREATE INDEX IF NOT EXISTS idx_payment_ledger_payment_id
    ON payment_ledger (payment_id);

ALTER TABLE outbox_events
    ADD CONSTRAINT outbox_event_type_not_empty
        CHECK (event_type <> '') NOT VALID;