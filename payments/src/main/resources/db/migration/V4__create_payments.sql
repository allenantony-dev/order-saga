-- One payment per order, whatever its outcome. The primary key is what stops a second charge.
CREATE TABLE payments (
    order_id     UUID        PRIMARY KEY,
    customer_id  BIGINT      NOT NULL,
    amount_paise BIGINT      NOT NULL CHECK (amount_paise > 0),
    status       TEXT        NOT NULL CHECK (status IN ('COMPLETED', 'FAILED')),
    reason       TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK ((status = 'FAILED') = (reason IS NOT NULL))
);
