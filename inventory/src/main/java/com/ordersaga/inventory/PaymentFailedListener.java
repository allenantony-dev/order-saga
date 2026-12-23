package com.ordersaga.inventory;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

@Component
public class PaymentFailedListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentFailedListener.class);

    private final ProcessedEvents processedEvents;
    private final ReservationRepository reservations;
    private final ObjectMapper json;

    public PaymentFailedListener(ProcessedEvents processedEvents, ReservationRepository reservations,
            ObjectMapper json) {
        this.processedEvents = processedEvents;
        this.reservations = reservations;
        this.json = json;
    }

    @KafkaListener(topics = Topics.PAYMENT_FAILED)
    @Transactional
    public void onPaymentFailed(String payload) {
        PaymentFailed event = json.readValue(payload, PaymentFailed.class);
        if (!processedEvents.add(event.eventId())) {
            log.info("orderId={} duplicate PaymentFailed ignored", event.orderId());
        } else if (reservations.release(event.orderId())) {
            log.info("orderId={} stock released", event.orderId());
        } else {
            log.warn("orderId={} has no reserved stock to release", event.orderId());
        }
    }
}
