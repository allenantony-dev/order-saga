package com.ordersaga.inventory;

import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class ProcessedEvents {

    private final JdbcClient jdbc;

    public ProcessedEvents(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Records the event and returns true, or returns false if it was already handled. It must share
     * the caller's transaction, so that the record and the effect are saved or lost together.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean add(UUID eventId) {
        return jdbc.sql("INSERT INTO processed_events (event_id) VALUES (:eventId) ON CONFLICT DO NOTHING")
                .param("eventId", eventId)
                .update() == 1;
    }
}
