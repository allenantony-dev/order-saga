CREATE TABLE wallets (
    customer_id   BIGINT PRIMARY KEY,
    balance_paise BIGINT NOT NULL CHECK (balance_paise >= 0)
);
