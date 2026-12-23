#!/usr/bin/env bash
# Proves an order survives inventory being down when it is placed.
#
# inventory is killed, not stopped politely, so it gets no chance to clean up or
# to leave its Kafka consumer group. The order must stay PENDING while inventory
# is down, then be CONFIRMED after it restarts, with the stock taken
# and the wallet charged exactly once.
#
# Kafka waits about 45s before it gives up on the killed consumer and lets the new
# one take over, so most of the run is spent waiting for that.

set -euo pipefail
cd "$(dirname "$0")/.."

ORDERS=http://localhost:8081
INVENTORY=http://localhost:8082
PAYMENTS=http://localhost:8083

post() { curl -sS --fail-with-body -H 'Content-Type: application/json' -d "$2" "$1"; }
field() { sed -E "s/.*\"$1\":\"?([^\",}]+).*/\1/"; }
status() { curl -sS --fail-with-body "$ORDERS/orders/$1" | field status; }
balance() { curl -sS --fail-with-body "$PAYMENTS/wallets/$1" | field balancePaise; }
stock() { curl -sS --fail-with-body "$INVENTORY/inventory/$1" | field stock; }
fail() { echo "FAIL: $*" >&2; exit 1; }

echo "Building and starting the services"
mvn -B -q package -DskipTests
docker compose up -d --build --wait --quiet-pull

# A new customer each run, because a customer can have only one wallet.
customer=$(date +%s)
post $PAYMENTS/wallets "{\"customerId\":$customer,\"balancePaise\":100000}" > /dev/null
echo "Created a wallet with 100000 paise for customer $customer"

product=$(post $INVENTORY/products '{"name":"Crash test","pricePaise":10000,"stock":10}' | field productId)
echo "Created product $product with 10 in stock"

docker compose kill inventory
echo "Killed inventory"

order=$(post $ORDERS/orders "{\"customerId\":$customer,\"productId\":$product,\"quantity\":3}" | field orderId)
echo "Placed order $order"

sleep 5
[ "$(status "$order")" = PENDING ] || fail "expected PENDING while inventory is down, got $(status "$order")"
echo "Order is PENDING while inventory is down"

docker compose up -d --wait inventory
echo "Restarted inventory"

for ((i = 0; i < 90; i++)); do
    result=$(status "$order")
    [ "$result" = PENDING ] || break
    sleep 1
done
[ "$result" = CONFIRMED ] || fail "expected CONFIRMED, got $result"
[ "$(stock "$product")" = 7 ] || fail "expected 7 left in stock, got $(stock "$product")"
[ "$(balance "$customer")" = 70000 ] || fail "expected 70000 paise left, got $(balance "$customer")"

echo "PASS: order is CONFIRMED, 3 of 10 were taken and 30000 paise charged, ${i}s after inventory was back"
