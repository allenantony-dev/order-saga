CREATE TABLE products (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name        TEXT   NOT NULL,
    price_paise BIGINT NOT NULL CHECK (price_paise > 0),
    stock       BIGINT NOT NULL CHECK (stock >= 0)
);
