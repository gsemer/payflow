CREATE TABLE payment_status_history (
    id UUID PRIMARY KEY,
    payment_id UUID NOT NULL REFERENCES payments(id) ON DELETE RESTRICT, 
    from_status VARCHAR(32) CHECK (from_status IN ('PENDING', 'PROCESSING')),
    to_status VARCHAR(32) NOT NULL CHECK (to_status IN ('PENDING', 'PROCESSING', 'SUCCEEDED', 'FAILED')),
    reason TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()

    CONSTRAINT check_payment_status_transition CHECK (
        (from_status IS NULL AND to_status = 'PENDING') OR 
        (from_status = 'PENDING' AND to_status IN ('PROCESSING', 'FAILED')) OR 
        (from_status = 'PROCESSING' AND to_status IN ('SUCCEEDED', 'FAILED'))
    )
);

CREATE INDEX idx_payment_status_history_payment_id ON payment_status_history(payment_id);