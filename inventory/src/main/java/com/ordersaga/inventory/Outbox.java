package com.ordersaga.inventory;

import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

@Repository
public class Outbox {

    private final JdbcClient jdbc;
    private final ObjectMapper json;

    public Outbox(JdbcClient jdbc, ObjectMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    /** MANDATORY: an event saved outside the transaction of its state change would defeat the outbox. */
    @Transactional(propagation = Propagation.MANDATORY)
    public void add(String topic, UUID orderId, Object event) {
        jdbc.sql("INSERT INTO outbox (topic, order_id, payload) VALUES (:topic, :orderId, :payload)")
                .param("topic", topic)
                .param("orderId", orderId)
                .param("payload", json.writeValueAsString(event))
                .update();
    }
}
