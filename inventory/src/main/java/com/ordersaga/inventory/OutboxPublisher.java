package com.ordersaga.inventory;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Sends saved events to Kafka. A row is marked published only after Kafka acknowledges it, so a
 * crash in between sends it again: delivery is at least once.
 */
@Component
@EnableScheduling
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);
    private static final int BATCH_SIZE = 100;

    private final JdbcClient jdbc;
    private final KafkaTemplate<String, String> kafka;
    private final TransactionTemplate transaction;

    public OutboxPublisher(JdbcClient jdbc, KafkaTemplate<String, String> kafka, TransactionTemplate transaction) {
        this.jdbc = jdbc;
        this.kafka = kafka;
        this.transaction = transaction;
    }

    private record Row(long id, String topic, UUID orderId, String payload) {
    }

    @Scheduled(fixedDelayString = "${outbox.poll-interval}")
    public void publishPending() {
        int published;
        do {
            published = transaction.execute(status -> publishBatch());
        } while (published == BATCH_SIZE);
    }

    private int publishBatch() {
        // The row locks last until commit, and SKIP LOCKED makes other instances take different rows.
        List<Row> rows = jdbc.sql("""
                        SELECT id, topic, order_id, payload FROM outbox
                        WHERE published_at IS NULL
                        ORDER BY id LIMIT :limit
                        FOR UPDATE SKIP LOCKED
                        """)
                .param("limit", BATCH_SIZE)
                .query(Row.class)
                .list();
        if (rows.isEmpty()) {
            return 0;
        }

        // Send everything before waiting, so a batch costs about one round trip instead of one per row.
        List<CompletableFuture<?>> sends = new ArrayList<>(rows.size());
        try {
            for (Row row : rows) {
                sends.add(kafka.send(row.topic(), row.orderId().toString(), row.payload()));
            }
        } catch (KafkaException e) {
            log.warn("orderId={} not published, will retry: {}", rows.get(sends.size()).orderId(), e.toString());
        }

        List<Long> acknowledged = new ArrayList<>(sends.size());
        for (int i = 0; i < sends.size(); i++) {
            Row row = rows.get(i);
            try {
                sends.get(i).join();
                acknowledged.add(row.id());
                log.info("orderId={} published to {}", row.orderId(), row.topic());
            } catch (CompletionException e) {
                log.warn("orderId={} not published, will retry: {}", row.orderId(), e.getCause().toString());
            }
        }
        if (!acknowledged.isEmpty()) {
            jdbc.sql("UPDATE outbox SET published_at = now() WHERE id IN (:ids)")
                    .param("ids", acknowledged)
                    .update();
        }
        return acknowledged.size();
    }
}
