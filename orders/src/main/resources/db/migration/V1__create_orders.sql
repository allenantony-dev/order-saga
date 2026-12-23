CREATE TABLE orders (
    id              UUID    PRIMARY KEY,
    idempotency_key TEXT    UNIQUE,
    customer_id     BIGINT  NOT NULL,
    product_id      BIGINT  NOT NULL,
    quantity        INTEGER NOT NULL CHECK (quantity > 0),
    status          TEXT    NOT NULL DEFAULT 'PENDING'
                    CHECK (status IN ('PENDING', 'CONFIRMED', 'CANCELLED', 'REJECTED'))
);
