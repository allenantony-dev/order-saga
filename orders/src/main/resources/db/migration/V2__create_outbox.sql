CREATE TABLE outbox (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic        TEXT NOT NULL,
    order_id     UUID NOT NULL,
    payload      TEXT NOT NULL,
    published_at TIMESTAMPTZ
);

-- Holds only unpublished rows, so polling stays fast however many events have been published.
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;
