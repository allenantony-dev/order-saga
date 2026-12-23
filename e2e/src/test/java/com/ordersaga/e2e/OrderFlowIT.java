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

    @BeforeAll
    static void startServices() throws Exception {
        orders = new ServiceProcess("orders", POSTGRES, KAFKA);
        inventory = new ServiceProcess("inventory", POSTGRES, KAFKA);
        orders.awaitStarted();
        inventory.awaitStarted();
    }

    @AfterAll
    static void stopServices() throws Exception {
        orders.close();
        inventory.close();
    }

    @Test
    void happyPathEndsInConfirmed() throws Exception {
        long productId = createProduct(10);

        JsonNode order = finishedOrder(productId, 3);

        assertThat(order.get("status").asString()).isEqualTo("CONFIRMED");
        assertThat(stockOf(productId)).isEqualTo(7);
    }

    @Test
    void anOrderForTooMuchStockIsRejected() throws Exception {
        long productId = createProduct(2);

        JsonNode order = finishedOrder(productId, 3);

        assertThat(order.get("status").asString()).isEqualTo("REJECTED");
        assertThat(order.get("reason").asString()).isEqualTo("Not enough stock");
        assertThat(stockOf(productId)).isEqualTo(2);
    }

    private static long createProduct(int stock) throws Exception {
        return inventory.post("/products", "{\"name\": \"Keyboard\", \"pricePaise\": 249900, \"stock\": " + stock + "}")
                .get("productId").asLong();
    }

    private static long stockOf(long productId) throws Exception {
        return inventory.get("/inventory/" + productId).get("stock").asLong();
    }

    /** Places an order and waits until it is no longer PENDING. */
    private static JsonNode finishedOrder(long productId, int quantity) throws Exception {
        JsonNode order = orders.post("/orders",
                "{\"customerId\": 1, \"productId\": " + productId + ", \"quantity\": " + quantity + "}");
        assertThat(order.get("status").asString()).isEqualTo("PENDING");

        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (order.get("status").asString().equals("PENDING") && System.nanoTime() < deadline) {
            Thread.sleep(100);
            order = orders.get("/orders/" + order.get("orderId").asString());
        }
        return order;
    }
}
