package com.ordersaga.inventory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.ObjectMapper;

@IntegrationTest
class PaymentFailedListenerTest {

    @Autowired
    ProductRepository products;

    @Autowired
    KafkaTemplate<String, String> kafka;

    @Autowired
    JdbcClient jdbc;

    @Autowired
    ObjectMapper json;

    long productId;

    @BeforeEach
    void createProduct() {
        productId = products.create("Keyboard", 249900, 10).productId();
    }

    @Test
    void duplicatePaymentFailedReleasesStockOnce() {
        UUID orderId = reservedOrder(3);
        PaymentFailed failed = new PaymentFailed(UUID.randomUUID(), orderId);

        send(Topics.PAYMENT_FAILED, orderId, failed);
        send(Topics.PAYMENT_FAILED, orderId, failed);
        awaitEverythingBefore(orderId);

        assertThat(stock()).isEqualTo(10);
    }

    @Test
    void aSecondFailureForTheSameOrderReleasesNothingMore() {
        UUID orderId = reservedOrder(3);

        send(Topics.PAYMENT_FAILED, orderId, new PaymentFailed(UUID.randomUUID(), orderId));
        send(Topics.PAYMENT_FAILED, orderId, new PaymentFailed(UUID.randomUUID(), orderId));
        awaitEverythingBefore(orderId);

        assertThat(stock()).isEqualTo(10);
    }

    @Test
    void onlyTheFailedOrdersStockIsReleased() {
        UUID failed = reservedOrder(3);
        reservedOrder(2);

        send(Topics.PAYMENT_FAILED, failed, new PaymentFailed(UUID.randomUUID(), failed));
        awaitEverythingBefore(failed);

        assertThat(stock()).isEqualTo(8);
    }

    /** Reserves stock the way a real order does, and returns its ID. */
    private UUID reservedOrder(int quantity) {
        UUID orderId = UUID.randomUUID();
        long before = stock();
        send(Topics.ORDER_CREATED, orderId, new OrderCreated(UUID.randomUUID(), orderId, 1, productId, quantity));
        await().atMost(Duration.ofSeconds(15)).until(() -> stock() == before - quantity);
        return orderId;
    }

    /** One key means one partition, so once this last event is handled the earlier ones have been too. */
    private void awaitEverythingBefore(UUID key) {
        UUID eventId = UUID.randomUUID();
        send(Topics.PAYMENT_FAILED, key, new PaymentFailed(eventId, UUID.randomUUID()));
        await().atMost(Duration.ofSeconds(15)).until(() ->
                jdbc.sql("SELECT count(*) FROM processed_events WHERE event_id = :id")
                        .param("id", eventId).query(Long.class).single() == 1);
    }

    private void send(String topic, UUID key, Object event) {
        kafka.send(topic, key.toString(), json.writeValueAsString(event)).join();
    }

    private long stock() {
        return products.find(productId).orElseThrow().stock();
    }
}
