package com.ordersaga.payments;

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
class StockReservedListenerTest {

    @Autowired
    WalletRepository wallets;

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
    void duplicateStockReservedChargesOnce() {
        wallets.create(201, 1000);
        StockReserved reserved = reservedFor(201, 300);
        StockReserved next = reservedFor(201, 100);

        // One key means one partition, so once the last event is handled the duplicate has been too.
        String key = reserved.orderId().toString();
        send(key, reserved);
        send(key, reserved);
        send(key, next);
        await().atMost(Duration.ofSeconds(15)).until(() -> !outboxOf(next.orderId()).isEmpty());

        assertThat(wallets.find(201)).contains(new Wallet(201, 600));
        assertThat(outboxOf(reserved.orderId())).hasSize(1);
    }

    @Test
    void aChargedOrderIsAnnouncedAsPaid() {
        wallets.create(202, 300);
        StockReserved reserved = reservedFor(202, 300);
        send(reserved.orderId().toString(), reserved);

        PaymentCompleted event = json.readValue(
                published(Topics.PAYMENT_COMPLETED, reserved.orderId()), PaymentCompleted.class);

        assertThat(event.orderId()).isEqualTo(reserved.orderId());
        assertThat(event.eventId()).isNotNull();
        assertThat(wallets.find(202)).contains(new Wallet(202, 0));
    }

    @Test
    void aLowBalanceFailsThePaymentAndTakesNothing() {
        wallets.create(203, 299);
        StockReserved reserved = reservedFor(203, 300);
        send(reserved.orderId().toString(), reserved);

        PaymentFailed event = json.readValue(
                published(Topics.PAYMENT_FAILED, reserved.orderId()), PaymentFailed.class);

        assertThat(event.reason()).isEqualTo("Not enough money in the wallet");
        assertThat(wallets.find(203)).contains(new Wallet(203, 299));
    }

    @Test
    void aMissingWalletFailsThePayment() {
        StockReserved reserved = reservedFor(999999, 300);
        send(reserved.orderId().toString(), reserved);

        PaymentFailed event = json.readValue(
                published(Topics.PAYMENT_FAILED, reserved.orderId()), PaymentFailed.class);

        assertThat(event.reason()).isEqualTo("Customer 999999 has no wallet");
    }

    @Test
    void unreadableEventsAreDeadLettered() {
        UUID orderId = UUID.randomUUID();
        kafka.send(Topics.STOCK_RESERVED, orderId.toString(), "not json").join();

        assertThat(published(Topics.STOCK_RESERVED + Topics.DLT, orderId)).isEqualTo("not json");
    }

    @Test
    void anEventIsNeverDeadLetteredBecauseTheDatabaseIsDown(CapturedOutput output) {
        wallets.create(204, 1000);
        StockReserved reserved = reservedFor(204, 300);

        postgres.getDockerClient().pauseContainerCmd(postgres.getContainerId()).exec();
        try {
            send(reserved.orderId().toString(), reserved);
            // Any other error is dead-lettered after attempt 6.
            await().atMost(Duration.ofSeconds(40))
                    .until(() -> output.getOut().contains("orderId=" + reserved.orderId() + " attempt 8 failed"));
        } finally {
            postgres.getDockerClient().unpauseContainerCmd(postgres.getContainerId()).exec();
        }

        published(Topics.PAYMENT_COMPLETED, reserved.orderId());
        assertThat(wallets.find(204)).contains(new Wallet(204, 700));
        assertThat(outboxOf(reserved.orderId())).hasSize(1);
    }

    private static StockReserved reservedFor(long customerId, long totalAmount) {
        return new StockReserved(UUID.randomUUID(), UUID.randomUUID(), customerId, totalAmount);
    }

    private void send(String key, StockReserved event) {
        kafka.send(Topics.STOCK_RESERVED, key, json.writeValueAsString(event)).join();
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
