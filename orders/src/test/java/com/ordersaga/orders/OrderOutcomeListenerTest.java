package com.ordersaga.orders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;

@IntegrationTest
class OrderOutcomeListenerTest {

    @Autowired
    OrderService service;

    @Autowired
    OrderRepository orders;

    @Autowired
    KafkaTemplate<String, String> kafka;

    @Autowired
    ConsumerFactory<String, String> consumers;

    @Autowired
    JdbcClient jdbc;

    @Test
    void paymentCompletedConfirmsTheOrder() {
        UUID orderId = service.place(null, 1, 2, 3).orderId();

        handle(Topics.PAYMENT_COMPLETED, orderId, "");

        assertThat(orders.find(orderId).orElseThrow().status()).isEqualTo(OrderStatus.CONFIRMED);
    }

    @Test
    void paymentFailedCancelsTheOrderWithTheReason() {
        UUID orderId = service.place(null, 1, 2, 3).orderId();

        handle(Topics.PAYMENT_FAILED, orderId, ", \"reason\": \"Customer 1 has no wallet\"");

        assertThat(orders.find(orderId)).contains(
                new Order(orderId, 1, 2, 3, OrderStatus.CANCELLED, "Customer 1 has no wallet"));
    }

    @Test
    void stockRejectedRejectsTheOrderWithTheReason() {
        UUID orderId = service.place(null, 1, 2, 3).orderId();

        handle(Topics.STOCK_REJECTED, orderId, ", \"reason\": \"Not enough stock\"");

        assertThat(orders.find(orderId)).contains(
                new Order(orderId, 1, 2, 3, OrderStatus.REJECTED, "Not enough stock"));
    }

    @Test
    void aFinishedOrderIsNotChangedByALaterEvent() {
        UUID orderId = service.place(null, 1, 2, 3).orderId();

        handle(Topics.PAYMENT_COMPLETED, orderId, "");
        handle(Topics.STOCK_REJECTED, orderId, ", \"reason\": \"Not enough stock\"");

        assertThat(orders.find(orderId)).contains(new Order(orderId, 1, 2, 3, OrderStatus.CONFIRMED, null));
    }

    @Test
    void unreadableEventsAreDeadLettered() {
        String key = UUID.randomUUID().toString();
        kafka.send(Topics.PAYMENT_COMPLETED, key, "not json").join();

        Properties fromStart = new Properties();
        fromStart.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        try (Consumer<String, String> consumer = consumers.createConsumer("dlt-reader", "", "", fromStart)) {
            consumer.subscribe(List.of(Topics.PAYMENT_COMPLETED + Topics.DLT));
            List<String> keys = new ArrayList<>();
            await().pollInSameThread().atMost(Duration.ofSeconds(15)).until(() -> {
                consumer.poll(Duration.ofMillis(100)).forEach(record -> keys.add(record.key()));
                return keys.contains(key);
            });
        }
    }

    /** Sends the event and waits until its transaction has committed. */
    private void handle(String topic, UUID orderId, String fields) {
        UUID eventId = UUID.randomUUID();
        kafka.send(topic, orderId.toString(),
                "{\"eventId\": \"%s\", \"orderId\": \"%s\"%s}".formatted(eventId, orderId, fields)).join();
        await().atMost(Duration.ofSeconds(15)).until(() ->
                jdbc.sql("SELECT count(*) FROM processed_events WHERE event_id = :id")
                        .param("id", eventId).query(Long.class).single() == 1);
    }
}
