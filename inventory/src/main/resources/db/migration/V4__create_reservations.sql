-- Remembers what each order took, so it can be given back if the payment fails.
CREATE TABLE reservations (
    order_id   UUID    PRIMARY KEY,
    product_id BIGINT  NOT NULL REFERENCES products (id),
    quantity   INTEGER NOT NULL CHECK (quantity > 0),
    status     TEXT    NOT NULL DEFAULT 'RESERVED' CHECK (status IN ('RESERVED', 'RELEASED'))
);
