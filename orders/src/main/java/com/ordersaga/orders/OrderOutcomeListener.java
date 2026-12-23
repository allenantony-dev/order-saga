package com.ordersaga.orders;

import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

/** Gives an order its final status once inventory or payments has decided its outcome. */
@Component
public class OrderOutcomeListener {

    private static final Logger log = LoggerFactory.getLogger(OrderOutcomeListener.class);

    private final ProcessedEvents processedEvents;
    private final OrderRepository orders;
    private final ObjectMapper json;

    public OrderOutcomeListener(ProcessedEvents processedEvents, OrderRepository orders, ObjectMapper json) {
        this.processedEvents = processedEvents;
        this.orders = orders;
        this.json = json;
    }

    @KafkaListener(topics = Topics.PAYMENT_COMPLETED)
    @Transactional
    public void onPaymentCompleted(String payload) {
        PaymentCompleted event = json.readValue(payload, PaymentCompleted.class);
        finish(event.eventId(), event.orderId(), OrderStatus.CONFIRMED, null);
    }

    @KafkaListener(topics = Topics.PAYMENT_FAILED)
    @Transactional
    public void onPaymentFailed(String payload) {
        PaymentFailed event = json.readValue(payload, PaymentFailed.class);
        finish(event.eventId(), event.orderId(), OrderStatus.CANCELLED, event.reason());
    }

    @KafkaListener(topics = Topics.STOCK_REJECTED)
    @Transactional
    public void onStockRejected(String payload) {
        StockRejected event = json.readValue(payload, StockRejected.class);
        finish(event.eventId(), event.orderId(), OrderStatus.REJECTED, event.reason());
    }

    private void finish(UUID eventId, UUID orderId, OrderStatus status, String reason) {
        if (!processedEvents.add(eventId)) {
            log.info("orderId={} duplicate event ignored", orderId);
        } else if (orders.finish(orderId, status, reason)) {
            log.info("orderId={} is now {}", orderId, status);
        } else {
            log.warn("orderId={} not changed to {}: it is no longer PENDING", orderId, status);
        }
    }
}
