# order-saga

An order processing system in Java 21 and Spring Boot. Its services share no database and never call each other. They communicate only through Kafka.

Placing an order takes three services: `orders` saves it, `inventory` reserves the stock and `payments` charges the wallet. No single transaction covers all three databases, so the interesting part is what happens when something fails in between: requests race, messages arrive twice, Kafka goes down, or a service is killed.

This is a saga: each service commits its own step, and if a later step fails, an earlier one is undone by another event. Wallets are fake, and no real money moves.

Each section under [The design, problem by problem](#the-design-problem-by-problem) is one of those failures and its fix, with the commit and what I saw before fixing it.

## How it works

```mermaid
sequenceDiagram
    actor Client
    participant orders
    participant inventory
    participant payments

    Client->>orders: POST /orders
    orders-->>Client: 202 PENDING
    orders->>inventory: order-created
    alt not enough stock
        inventory->>orders: stock-rejected
        Note over orders: REJECTED
    else stock reserved
        inventory->>payments: stock-reserved
        alt wallet charged
            payments->>orders: payment-completed
            Note over orders: CONFIRMED
        else payment failed
            payments->>orders: payment-failed
            Note over orders: CANCELLED
            payments->>inventory: payment-failed
            Note over inventory: stock released
        end
    end
```

Every arrow between two services is a Kafka topic, and each service has its own database.

1. `POST /orders` saves the order as `PENDING` and returns `202` straight away.
2. `inventory` tries to reserve the stock. If it can't, the order becomes `REJECTED`.
3. `payments` tries to charge the wallet. If it can, the order becomes `CONFIRMED`.
4. If it can't, the order becomes `CANCELLED` and `inventory` puts the stock back.

Rejected and cancelled orders carry a reason, such as "Not enough stock" or "Customer 7 has no wallet".

| Service | Port | Endpoints |
|---|---|---|
| `orders` | 8081 | `POST /orders`, `GET /orders/{id}` |
| `inventory` | 8082 | `POST /products`, `GET /inventory/{productId}`, `POST /inventory/{productId}/restock` |
| `payments` | 8083 | `POST /wallets`, `GET /wallets/{customerId}`, `POST /wallets/{customerId}/topup` |

Money is a whole number of paise. Errors use the RFC 9457 problem format, and validation errors name every invalid field.

## Run it

You need Java 21, Maven and Docker.

```bash
mvn package -DskipTests
docker compose up -d --build --wait
```

Create a wallet and a product, then order it with the `productId` you get back:

```bash
curl -s localhost:8083/wallets -H 'Content-Type: application/json' \
  -d '{"customerId": 1, "balancePaise": 1000000}'

curl -s localhost:8082/products -H 'Content-Type: application/json' \
  -d '{"name": "Keyboard", "pricePaise": 249900, "stock": 10}'

curl -s localhost:8081/orders -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: my-first-order' \
  -d '{"customerId": 1, "productId": 1, "quantity": 3}'

curl -s localhost:8081/orders/<orderId>
```

The order costs 749,700 paise, so it is `CONFIRMED`. Order again with a new key and it is `CANCELLED`, because only 250,300 paise are left.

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

Charging a wallet works the same way, with `balance_paise >= :amountPaise`.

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

[`4712072`](https://github.com/allenantony-dev/order-saga/commit/4712072) · [`825b18c`](https://github.com/allenantony-dev/order-saga/commit/825b18c)

If a poller crashes after Kafka acknowledges an event but before the row is marked, the event is sent again. Without protection, a repeated order for 3 items took 6, and a repeated charge took the money twice.

Each consumer records the `eventId` in `processed_events`, in the same transaction as the change it makes. A repeated event finds its ID already there and does nothing. Order updates also apply only to `PENDING` orders, so a late event can't change a finished one.

### A different event asks for the same payment

[`b502aec`](https://github.com/allenantony-dev/order-saga/commit/b502aec)

`processed_events` recognises an event by its ID, so it can't catch a second `StockReserved` for the same order with a new ID. `inventory` doesn't send one today, but a bug or a hand-made replay could. When I sent one, a paid order was charged again, and an order that had already failed was charged after a top-up.

`payments` now has a row for every order it has handled, with the customer, amount, status (`COMPLETED` or `FAILED`), reason and time. `order_id` is the primary key, and the row is inserted before the wallet is touched, in the same transaction as the charge and the outgoing event. If the order already has a row, nothing is charged and no second result is sent.

### The payment fails after the stock is reserved

[`7359c88`](https://github.com/allenantony-dev/order-saga/commit/7359c88) · [`2cb796b`](https://github.com/allenantony-dev/order-saga/commit/2cb796b)

In v1, reserving the stock was enough to confirm an order. With `payments` running, that confirmed an order for a customer whose wallet was empty. Now only `PaymentCompleted` confirms.

When the payment fails, the stock has already been taken and committed, so there is nothing to roll back. `inventory` has to undo it, and must do so exactly once: without protection, two failure events for one order turned 10 items into 13. A `reservations` row remembers what each order took, and one statement both releases it and returns the stock:

```sql
WITH released AS (
    UPDATE reservations SET status = 'RELEASED'
    WHERE order_id = :orderId AND status = 'RESERVED'
    RETURNING product_id, quantity
)
UPDATE products SET stock = stock + released.quantity
FROM released WHERE products.id = released.product_id
```

`orders` and `inventory` react to the failure separately, so an order can show `CANCELLED` a moment before its stock is back.

### An event keeps failing

[`fdd42fb`](https://github.com/allenantony-dev/order-saga/commit/fdd42fb) · [`667ab04`](https://github.com/allenantony-dev/order-saga/commit/667ab04)

Spring Kafka's default is 10 quick attempts, then the event is skipped. During a 10-second failure it gave up after 4.5 seconds and the event was gone.

What happens now depends on the error:

| Error | Retries | Then |
|---|---|---|
| Database unavailable: no connection, lost connection, timeout | No limit, pausing at most 10s | Handled when the database returns |
| Unreadable JSON | None | Dead-letter topic |
| Anything else | 5, after 1, 2, 4, 8 and 16s | Dead-letter topic |

The first row matters because an outage says nothing about the event. With a fixed limit, a long enough outage would dead-letter valid orders. An unknown product, too little stock, a missing wallet or a low balance isn't an error at all: it's a normal `StockRejected` or `PaymentFailed`.

The cost is that later events on the same partition wait during the retries.

### A service is killed

[`bfc1cac`](https://github.com/allenantony-dev/order-saga/commit/bfc1cac)

`scripts/crash-test.sh` kills `inventory`, places an order, checks that it stays `PENDING`, restarts `inventory`, and checks that the order is `CONFIRMED`, with the stock taken and the wallet charged once.

```
Created a wallet with 100000 paise for customer 1798005936
Created product 6 with 10 in stock
Killed inventory
Placed order fc68d88f-0cdd-4927-b40a-c1f7af171d41
Order is PENDING while inventory is down
Restarted inventory
PASS: order is CONFIRMED, 3 of 10 were taken and 30000 paise charged, 40s after inventory was back
```

Most of those 40 seconds are Kafka waiting to be sure the killed consumer is gone before giving its partitions to the new one.

### Why the services share no code

Each service has its own copy of the outbox and the event classes. A shared library would be shorter, but changing it would mean releasing all three services together. What they share is the JSON on each topic, and each one reads only the fields it needs.

## Tests

72 tests run against real Postgres and Kafka through Testcontainers. They fail without Docker rather than skipping. [CI](https://github.com/allenantony-dev/order-saga/actions/workflows/ci.yml) runs all of them and the crash test on every push.

| Scenario | Result |
|---|---|
| 20 concurrent reservations for 10 items | Exactly 10 succeed, 50 runs out of 50 |
| 10 simultaneous requests with one idempotency key | 1 order, 50 runs out of 50 |
| 20 concurrent charges on a wallet that covers 10 | Exactly 10 succeed |
| `OrderCreated` delivered twice | Stock reserved once |
| `StockReserved` delivered twice | Wallet charged once |
| Second `StockReserved` with a new ID, order already paid | Not charged again |
| Second `StockReserved` with a new ID, payment already failed | Not charged, even after a top-up |
| Completed and failed payments | Recorded with status and reason |
| `PaymentFailed` delivered twice | Stock released once |
| Order placed while Kafka is unresponsive | Event published when it returns |
| Database down for longer than the normal retries last | Event handled when it returns, not dead-lettered |
| Order placed while `inventory` is dead | `CONFIRMED` after the restart |
| All three real jars, enough money | `CONFIRMED`, stock taken, wallet charged |
| All three real jars, wallet 1 paisa short | `CANCELLED`, stock restored, wallet unchanged |
| All three real jars, too little stock | `REJECTED`, wallet unchanged |

The repeated runs were done by hand. CI runs each test once.

## Known limitations

- **Payments are fake.** A wallet is a row in a table, and there is no payment provider.
- **Dead-lettered events are not replayed.** Someone has to find the cause and send them again by hand.
- **A dead-lettered event leaves its order half done.** After a `StockReserved`, the order stays `PENDING` with its stock held. After a `PaymentFailed`, the same can happen, depending on which service failed. After a `PaymentCompleted`, the customer has been charged but the order stays `PENDING`.
- **`PENDING` orders have no timeout.** If a reply never comes, the order waits forever.
- **One product per order.**
- **Restocks and top-ups are not idempotent.** A retried request adds the stock or money twice.
- **Idempotency keys are shared by all customers and never expire.** There is no login, so there is no trusted customer to tie them to.
- **`outbox` and `processed_events` are never cleaned up.** Polling stays fast because its index holds only unpublished rows, but the tables keep growing.
- **Local setup only.** There is one Kafka broker with no replicas, no authentication, and development passwords in the config files.
