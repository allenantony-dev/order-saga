# order-saga

An order processing system in Java 21 and Spring Boot. Its services share no database and never call each other. They communicate only through Kafka.

Placing an order takes two services: `orders` saves it and `inventory` reserves the stock. No single transaction covers both databases, so the interesting part is what happens when something fails in between: requests race, messages arrive twice, Kafka goes down, or a service is killed.

Each section under [The design, problem by problem](#the-design-problem-by-problem) is one of those failures and its fix, with the commit and what I saw before fixing it.

> **Status: v1, two services.** `orders` and `inventory` work end to end. `payments` is only a skeleton: it starts, but has no endpoints and takes no part in the flow. For now, reserving the stock is enough to confirm an order.

## How it works

```mermaid
flowchart LR
    client([Client])

    subgraph orders
        oapi[REST API] --> odb[(orders db<br/>+ outbox)]
        odb --> opoll[Outbox poller]
        olisten[Stock listener] --> odb
    end

    subgraph inventory
        ilisten[Order listener] --> idb[(inventory db<br/>+ outbox)]
        idb --> ipoll[Outbox poller]
        iapi[REST API] --> idb
    end

    client -->|POST /orders| oapi
    client -->|products, stock| iapi
    opoll -->|order-created| ilisten
    ipoll -->|stock-reserved<br/>stock-rejected| olisten
```

1. `POST /orders` saves the order as `PENDING` and returns `202` straight away.
2. `inventory` receives `OrderCreated` and tries to reserve the stock.
3. `StockReserved` makes the order `CONFIRMED`. `StockRejected` makes it `REJECTED`, with a reason.

| Service | Port | Endpoints |
|---|---|---|
| `orders` | 8081 | `POST /orders`, `GET /orders/{id}` |
| `inventory` | 8082 | `POST /products`, `GET /inventory/{productId}`, `POST /inventory/{productId}/restock` |

Money is a whole number of paise. Errors use the RFC 9457 problem format, and validation errors name every invalid field.

## Run it

You need Java 21, Maven and Docker.

```bash
mvn package -DskipTests
docker compose up -d --build --wait
```

Create a product, then order it with the `productId` you get back:

```bash
curl -s localhost:8082/products -H 'Content-Type: application/json' \
  -d '{"name": "Keyboard", "pricePaise": 249900, "stock": 10}'

curl -s localhost:8081/orders -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: my-first-order' \
  -d '{"customerId": 1, "productId": 1, "quantity": 3}'

curl -s localhost:8081/orders/<orderId>
```

Tests need Docker running. They start their own Postgres and Kafka:

```bash
mvn verify              # every test, including the real jars running together
scripts/crash-test.sh   # kills inventory while an order is placed
```

## The design, problem by problem

### Two buyers, one item

[`54ce478`](https://github.com/allenantony-dev/order-saga/commit/54ce478)

Reading the stock, checking it in Java and writing it back lets concurrent buyers act on the same number. With 20 buyers and 10 items, all 20 succeeded, in 5 runs out of 5. A `CHECK (stock >= 0)` didn't help, because each buyer wrote back a valid number.

The check and the write are now one statement, so Postgres makes buyers take turns on the row:

```sql
UPDATE products SET stock = stock - :quantity
WHERE id = :id AND stock >= :quantity
```

### A client retries a request

[`5a108a5`](https://github.com/allenantony-dev/order-saga/commit/5a108a5)

A client that times out can't know whether its order was placed. An optional `Idempotency-Key` header makes retrying safe: the same key and body returns the original order, and the same key with a different body returns `422`.

Looking the key up before inserting passes a simple retry test, but simultaneous requests all find nothing and all insert. A unique constraint with `ON CONFLICT DO NOTHING` lets the database pick one winner, and the others return its order.

### Kafka is down when an order is placed

[`a851902`](https://github.com/allenantony-dev/order-saga/commit/a851902)

Saving to Postgres and sending to Kafka are two separate steps. When I stopped Kafka between them, the client got its `202`, the event was lost, and the order stayed `PENDING` forever.

The event is now a row in an `outbox` table, written in the same transaction as the order. A poller sends the rows and marks one as published only after Kafka acknowledges it. Several pollers can run at once, because `FOR UPDATE SKIP LOCKED` gives each one different rows.

> My first test for this passed without the outbox too. It paused the Kafka container, and the "lost" message was probably waiting in a network buffer that Kafka read when it resumed. The test now makes the producer drop its connection before the order is placed.

### The same event arrives twice

[`4712072`](https://github.com/allenantony-dev/order-saga/commit/4712072)

If a poller crashes after Kafka acknowledges an event but before the row is marked, the event is sent again. Without protection, a repeated order for 3 items took 6.

Each consumer records the `eventId` in `processed_events`, in the same transaction as the change it makes. A repeated event finds its ID already there and does nothing. Order updates also apply only to `PENDING` orders, so a late event can't change a finished one.

### An event keeps failing

[`fdd42fb`](https://github.com/allenantony-dev/order-saga/commit/fdd42fb) · [`667ab04`](https://github.com/allenantony-dev/order-saga/commit/667ab04)

Spring Kafka's default is 10 quick attempts, then the event is skipped. During a 10-second failure it gave up after 4.5 seconds and the event was gone.

What happens now depends on the error:

| Error | Retries | Then |
|---|---|---|
| Database unavailable: no connection, lost connection, timeout | No limit, pausing at most 10s | Handled when the database returns |
| Unreadable JSON | None | Dead-letter topic |
| Anything else | 5, after 1, 2, 4, 8 and 16s | Dead-letter topic |

The first row matters because an outage says nothing about the event. With a fixed limit, a long enough outage would dead-letter valid orders. An unknown product or too little stock isn't an error at all: it's a normal `StockRejected`.

The cost is that later events on the same partition wait during the retries.

### A service is killed

[`bfc1cac`](https://github.com/allenantony-dev/order-saga/commit/bfc1cac)

`scripts/crash-test.sh` kills `inventory`, places an order, checks that it stays `PENDING`, restarts `inventory`, and checks that the order is `CONFIRMED` with the stock taken once.

```
Created product 2 with 10 in stock
Killed inventory
Placed order 763cb378-01db-4f44-bc8c-57260464758a
Order is PENDING while inventory is down
Restarted inventory
PASS: order is CONFIRMED and 3 of 10 were taken, 35s after inventory was back
```

Most of those 35 seconds are Kafka waiting to be sure the killed consumer is gone before giving its partitions to the new one.

### Why the services share no code

`orders` and `inventory` each have their own copy of the outbox and the event classes. A shared library would be shorter, but changing it would mean releasing both services together. What they share is the JSON on each topic, and each one reads only the fields it needs.

## Tests

47 tests run against real Postgres and Kafka through Testcontainers. They fail without Docker rather than skipping. [CI](https://github.com/allenantony-dev/order-saga/actions/workflows/ci.yml) runs all of them and the crash test on every push.

| Scenario | Result |
|---|---|
| 20 concurrent reservations for 10 items | Exactly 10 succeed, 50 runs out of 50 |
| 10 simultaneous requests with one idempotency key | 1 order, 50 runs out of 50 |
| `OrderCreated` delivered twice | Stock reserved once |
| Order placed while Kafka is unresponsive | Event published when it returns |
| Database down for longer than the normal retries last | Event handled when it returns, not dead-lettered |
| Order placed while `inventory` is dead | `CONFIRMED` after the restart |
| Both real jars running together | Ends in `CONFIRMED`, or `REJECTED` with too little stock |

The repeated runs were done by hand. CI runs each test once.

## Known limitations

- **`payments` is a skeleton.** Orders are confirmed without being paid for.
- **Dead-lettered events are not replayed.** Someone has to find the cause and send them again by hand.
- **A dead-lettered event leaves its order `PENDING`.** If it was a `StockReserved`, the stock stays held as well.
- **`PENDING` orders have no timeout.** If a reply never comes, the order waits forever.
- **One product per order.**
- **Restocking is not idempotent.** A retried restock adds the stock twice.
- **Idempotency keys are shared by all customers and never expire.** There is no login, so there is no trusted customer to tie them to.
- **`outbox` and `processed_events` are never cleaned up.** Polling stays fast because its index holds only unpublished rows, but the tables keep growing.
- **Local setup only.** There is one Kafka broker with no replicas, no authentication, and development passwords in the config files.
