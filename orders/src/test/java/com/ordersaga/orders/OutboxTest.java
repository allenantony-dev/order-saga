package com.ordersaga.orders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.ConsumerFactory;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.ObjectMapper;

@IntegrationTest
class OutboxTest {

    @Autowired
    OrderService service;

    @Autowired
    OutboxPublisher publisher;

    @Autowired
    JdbcClient jdbc;

    @Autowired
    ConsumerFactory<String, String> consumers;

    @Autowired
    KafkaContainer kafka;

    @Autowired
    ObjectMapper json;

    @Test
    void placingAnOrderPublishesOrderCreatedKeyedByOrderId() {
        Order order = service.place(null, 1, 2, 3);

        List<ConsumerRecord<String, String>> records = recordsFor(Set.of(order.orderId()));

        assertThat(records).hasSize(1);
        OrderCreated event = json.readValue(records.getFirst().value(), OrderCreated.class);
        assertThat(event).isEqualTo(new OrderCreated(event.eventId(), order.orderId(), 1, 2, 3));
        assertThat(event.eventId()).isNotNull();
    }

    @Test
    void anOrderPlacedWhileKafkaIsDownIsPublishedWhenItReturns() throws Exception {
        // Publishing once first gives the producer a working connection to lose.
        recordsFor(Set.of(service.place(null, 1, 2, 3).orderId()));

        Order order;
        kafka.getDockerClient().pauseContainerCmd(kafka.getContainerId()).exec();
        try {
            // A paused broker still has open sockets and would read whatever is waiting in them when it
            // resumes. This order makes the producer time out and drop its connection first.
            service.place(null, 1, 2, 3);
            Thread.sleep(3000);

            order = service.place(null, 1, 2, 3);
            // Longer than delivery.timeout.ms, so the producer has given up on this order as well.
            Thread.sleep(4000);
        } finally {
            kafka.getDockerClient().unpauseContainerCmd(kafka.getContainerId()).exec();
        }

        // At least once: a send that timed out may still have reached Kafka before the retry.
        assertThat(recordsFor(Set.of(order.orderId()))).isNotEmpty();
    }

    @Test
    void anOrderIsNotSavedIfItsEventCannotBe() {
        String key = UUID.randomUUID().toString();
        // Rejects new events while still letting the poller mark existing ones as published.
        jdbc.sql("ALTER TABLE outbox ADD CONSTRAINT reject_new CHECK (published_at IS NOT NULL) NOT VALID").update();
        try {
            assertThatThrownBy(() -> service.place(key, 1, 2, 3))
                    .isInstanceOf(DataIntegrityViolationException.class);
        } finally {
            jdbc.sql("ALTER TABLE outbox DROP CONSTRAINT reject_new").update();
        }

        assertThat(jdbc.sql("SELECT count(*) FROM orders WHERE idempotency_key = :key")
                .param("key", key).query(Long.class).single()).isZero();
    }

    @Test
    void aRepeatedIdempotencyKeyDoesNotAddASecondEvent() {
        String key = UUID.randomUUID().toString();
        Order order = service.place(key, 1, 2, 3);
        service.place(key, 1, 2, 3);

        assertThat(jdbc.sql("SELECT count(*) FROM outbox WHERE order_id = :id")
                .param("id", order.orderId()).query(Long.class).single()).isEqualTo(1);
    }

    @Test
    void concurrentPollersPublishEachEventOnce() throws Exception {
        Set<UUID> orderIds = new HashSet<>();
        try (ExecutorService pollers = Executors.newFixedThreadPool(4)) {
            List<Future<?>> polls = new ArrayList<>();
            for (int i = 0; i < 200; i++) {
                orderIds.add(service.place(null, 1, 2, 3).orderId());
                polls.add(pollers.submit(publisher::publishPending));
            }
            for (Future<?> poll : polls) {
                poll.get();
            }
        }

        assertThat(recordsFor(orderIds)).hasSize(200);
    }

    /** Reads the topic from the start until every order has a record, then 1s more to catch duplicates. */
    private List<ConsumerRecord<String, String>> recordsFor(Set<UUID> orderIds) {
        Properties fromStart = new Properties();
        fromStart.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        List<ConsumerRecord<String, String>> found = new ArrayList<>();
        Set<UUID> missing = new HashSet<>(orderIds);
        try (Consumer<String, String> consumer =
                consumers.createConsumer(UUID.randomUUID().toString(), "", "", fromStart)) {
            consumer.subscribe(List.of(Topics.ORDER_CREATED));
            long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
            while (System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(200))) {
                    UUID orderId = UUID.fromString(record.key());
                    if (orderIds.contains(orderId)) {
                        found.add(record);
                        if (missing.remove(orderId) && missing.isEmpty()) {
                            deadline = System.nanoTime() + Duration.ofSeconds(1).toNanos();
                        }
                    }
                }
            }
        }
        return found;
    }
}
