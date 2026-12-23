package com.ordersaga.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.JsonNode;

@Testcontainers
class OrderFlowIT {

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17-alpine");

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0");

    static ServiceProcess orders;
    static ServiceProcess inventory;
    static ServiceProcess payments;

    @BeforeAll
    static void startServices() throws Exception {
        orders = new ServiceProcess("orders", POSTGRES, KAFKA);
        inventory = new ServiceProcess("inventory", POSTGRES, KAFKA);
        payments = new ServiceProcess("payments", POSTGRES, KAFKA);
        orders.awaitStarted();
        inventory.awaitStarted();
        payments.awaitStarted();
    }

    @AfterAll
    static void stopServices() throws Exception {
        orders.close();
        inventory.close();
        payments.close();
    }

    @Test
    void happyPathEndsInConfirmed() throws Exception {
        createWallet(1, 1_000_000);
        long productId = createProduct(10);

        JsonNode order = finishedOrder(1, productId, 3);

        assertThat(order.get("status").asString()).isEqualTo("CONFIRMED");
        assertThat(stockOf(productId)).isEqualTo(7);
        assertThat(balanceOf(1)).isEqualTo(250_300);
    }

    @Test
    void aFailedPaymentCancelsTheOrderAndReleasesTheStock() throws Exception {
        createWallet(3, 749_699);
        long productId = createProduct(10);

        JsonNode order = finishedOrder(3, productId, 3);

        assertThat(order.get("status").asString()).isEqualTo("CANCELLED");
        assertThat(order.get("reason").asString()).isEqualTo("Not enough money in the wallet");
        // orders and inventory each react to PaymentFailed, so the stock may return a moment later.
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (stockOf(productId) != 10 && System.nanoTime() < deadline) {
            Thread.sleep(100);
        }
        assertThat(stockOf(productId)).isEqualTo(10);
        assertThat(balanceOf(3)).isEqualTo(749_699);
    }

    @Test
    void anOrderForTooMuchStockIsRejected() throws Exception {
        createWallet(2, 1_000_000);
        long productId = createProduct(2);

        JsonNode order = finishedOrder(2, productId, 3);

        assertThat(order.get("status").asString()).isEqualTo("REJECTED");
        assertThat(order.get("reason").asString()).isEqualTo("Not enough stock");
        assertThat(stockOf(productId)).isEqualTo(2);
        assertThat(balanceOf(2)).isEqualTo(1_000_000);
    }

    private static void createWallet(long customerId, long balancePaise) throws Exception {
        payments.post("/wallets", "{\"customerId\": " + customerId + ", \"balancePaise\": " + balancePaise + "}");
    }

    private static long balanceOf(long customerId) throws Exception {
        return payments.get("/wallets/" + customerId).get("balancePaise").asLong();
    }

    private static long createProduct(int stock) throws Exception {
        return inventory.post("/products", "{\"name\": \"Keyboard\", \"pricePaise\": 249900, \"stock\": " + stock + "}")
                .get("productId").asLong();
    }

    private static long stockOf(long productId) throws Exception {
        return inventory.get("/inventory/" + productId).get("stock").asLong();
    }

    /** Places an order and waits until it is no longer PENDING. */
    private static JsonNode finishedOrder(long customerId, long productId, int quantity) throws Exception {
        JsonNode order = orders.post("/orders",
                "{\"customerId\": " + customerId + ", \"productId\": " + productId + ", \"quantity\": " + quantity + "}");
        assertThat(order.get("status").asString()).isEqualTo("PENDING");

        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (order.get("status").asString().equals("PENDING") && System.nanoTime() < deadline) {
            Thread.sleep(100);
            order = orders.get("/orders/" + order.get("orderId").asString());
        }
        return order;
    }
}
