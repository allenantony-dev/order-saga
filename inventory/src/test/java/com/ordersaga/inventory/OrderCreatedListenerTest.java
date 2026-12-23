package com.ordersaga.inventory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.UUID;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.ObjectMapper;

@IntegrationTest
@ExtendWith(OutputCaptureExtension.class)
class OrderCreatedListenerTest {

    @Autowired
    ProductRepository products;

    @Autowired
    KafkaTemplate<String, String> kafka;

    @Autowired
    ConsumerFactory<String, String> consumers;

    @Autowired
    PostgreSQLContainer postgres;

    @Autowired
    JdbcClient jdbc;

    @Autowired
    ObjectMapper json;

    @Test
    void duplicateOrderCreatedReservesStockOnce() {
        long productId = products.create("Keyboard", 249900, 10).productId();
        OrderCreated order = orderFor(productId, 3);
        OrderCreated next = orderFor(productId, 1);

        // One key means one partition, so once the last event is handled the duplicate has been too.
        String key = order.orderId().toString();
        send(key, order);
        send(key, order);
        send(key, next);
        await().atMost(Duration.ofSeconds(15)).until(() -> !outboxOf(next.orderId()).isEmpty());

        assertThat(products.find(productId).orElseThrow().stock()).isEqualTo(6);
        assertThat(outboxOf(order.orderId())).hasSize(1);
    }

    @Test
    void reservedStockIsAnnouncedWithTheTotalPrice() {
        long productId = products.create("Mouse", 99900, 5).productId();
        OrderCreated order = orderFor(productId, 2);
        send(order.orderId().toString(), order);

        StockReserved event = json.readValue(published(Topics.STOCK_RESERVED, order.orderId()), StockReserved.class);

        assertThat(event).isEqualTo(new StockReserved(event.eventId(), order.orderId(), order.customerId(), 199800));
        assertThat(event.eventId()).isNotNull();
    }

    @Test
    void tooLittleStockIsRejectedAndTakesNothing() {
        long productId = products.create("Desk", 899900, 2).productId();
        OrderCreated order = orderFor(productId, 3);
        send(order.orderId().toString(), order);

        StockRejected event = json.readValue(published(Topics.STOCK_REJECTED, order.orderId()), StockRejected.class);

        assertThat(event.reason()).isEqualTo("Not enough stock");
        assertThat(products.find(productId).orElseThrow().stock()).isEqualTo(2);
    }

    @Test
    void unknownProductIsRejected() {
        OrderCreated order = orderFor(999999, 1);
        send(order.orderId().toString(), order);

        StockRejected event = json.readValue(published(Topics.STOCK_REJECTED, order.orderId()), StockRejected.class);

        assertThat(event.reason()).isEqualTo("Product 999999 does not exist");
    }

    @Test
    void anEventSurvivesATemporaryFailure() throws Exception {
        long productId = products.create("Lamp", 50000, 10).productId();
        OrderCreated order = orderFor(productId, 3);

        jdbc.sql("ALTER TABLE processed_events ADD CONSTRAINT outage CHECK (false) NOT VALID").update();
        try {
            send(order.orderId().toString(), order);
            Thread.sleep(1000);
        } finally {
            jdbc.sql("ALTER TABLE processed_events DROP CONSTRAINT outage").update();
        }

        published(Topics.STOCK_RESERVED, order.orderId());
        assertThat(products.find(productId).orElseThrow().stock()).isEqualTo(7);
    }

    @Test
    void anEventIsNeverDeadLetteredBecauseTheDatabaseIsDown(CapturedOutput output) {
        long productId = products.create("Shelf", 150000, 10).productId();
        OrderCreated order = orderFor(productId, 3);

        postgres.getDockerClient().pauseContainerCmd(postgres.getContainerId()).exec();
        try {
            send(order.orderId().toString(), order);
            // Any other error is dead-lettered after attempt 6.
            await().atMost(Duration.ofSeconds(40))
                    .until(() -> output.getOut().contains("orderId=" + order.orderId() + " attempt 8 failed"));
        } finally {
            postgres.getDockerClient().unpauseContainerCmd(postgres.getContainerId()).exec();
        }

        published(Topics.STOCK_RESERVED, order.orderId());
        assertThat(products.find(productId).orElseThrow().stock()).isEqualTo(7);
        assertThat(outboxOf(order.orderId())).hasSize(1);
    }

    @Test
    void anEventThatKeepsFailingIsDeadLetteredAndDoesNotBlockTheNext() {
        long productId = products.create("Chair", 350000, 10).productId();
        OrderCreated failing = orderFor(productId, 3);
        OrderCreated next = orderFor(productId, 1);
        String key = failing.orderId().toString();

        jdbc.sql("ALTER TABLE processed_events ADD CONSTRAINT poison CHECK (event_id <> '%s') NOT VALID"
                .formatted(failing.eventId())).update();
        try {
            send(key, failing);
            send(key, next);
            await().atMost(Duration.ofSeconds(15)).until(() -> !outboxOf(next.orderId()).isEmpty());
        } finally {
            jdbc.sql("ALTER TABLE processed_events DROP CONSTRAINT poison").update();
        }

        assertThat(json.readValue(published(Topics.ORDER_CREATED + Topics.DLT, failing.orderId()), OrderCreated.class))
                .isEqualTo(failing);
        assertThat(products.find(productId).orElseThrow().stock()).isEqualTo(9);
    }

    @Test
    void unreadableEventsAreDeadLettered() {
        UUID orderId = UUID.randomUUID();
        kafka.send(Topics.ORDER_CREATED, orderId.toString(), "not json").join();

        assertThat(published(Topics.ORDER_CREATED + Topics.DLT, orderId)).isEqualTo("not json");
    }

    private static OrderCreated orderFor(long productId, int quantity) {
        return new OrderCreated(UUID.randomUUID(), UUID.randomUUID(), 1, productId, quantity);
    }

    private void send(String key, OrderCreated event) {
        kafka.send(Topics.ORDER_CREATED, key, json.writeValueAsString(event)).join();
    }

    private List<String> outboxOf(UUID orderId) {
        return jdbc.sql("SELECT payload FROM outbox WHERE order_id = :id")
                .param("id", orderId).query(String.class).list();
    }

    private String published(String topic, UUID orderId) {
        Properties fromStart = new Properties();
        fromStart.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        try (Consumer<String, String> consumer =
                consumers.createConsumer(UUID.randomUUID().toString(), "", "", fromStart)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
            while (System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(200))) {
                    if (record.key().equals(orderId.toString())) {
                        return record.value();
                    }
                }
            }
        }
        throw new AssertionError("Nothing on " + topic + " for order " + orderId);
    }
}
