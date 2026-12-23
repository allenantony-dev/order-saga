package com.ordersaga.inventory;

import java.util.Optional;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

@Component
public class OrderCreatedListener {

    private static final Logger log = LoggerFactory.getLogger(OrderCreatedListener.class);

    private final ProcessedEvents processedEvents;
    private final ProductRepository products;
    private final ReservationRepository reservations;
    private final Outbox outbox;
    private final ObjectMapper json;

    public OrderCreatedListener(ProcessedEvents processedEvents, ProductRepository products,
            ReservationRepository reservations, Outbox outbox, ObjectMapper json) {
        this.processedEvents = processedEvents;
        this.products = products;
        this.reservations = reservations;
        this.outbox = outbox;
        this.json = json;
    }

    @KafkaListener(topics = Topics.ORDER_CREATED)
    @Transactional
    public void onOrderCreated(String payload) {
        OrderCreated event = json.readValue(payload, OrderCreated.class);
        UUID orderId = event.orderId();
        if (!processedEvents.add(event.eventId())) {
            log.info("orderId={} duplicate OrderCreated ignored", orderId);
            return;
        }

        Optional<Long> totalAmount = products.reserve(event.productId(), event.quantity());
        if (totalAmount.isPresent()) {
            reservations.create(orderId, event.productId(), event.quantity());
            outbox.add(Topics.STOCK_RESERVED, orderId,
                    new StockReserved(UUID.randomUUID(), orderId, event.customerId(), totalAmount.get()));
            log.info("orderId={} reserved {} of product {}", orderId, event.quantity(), event.productId());
        } else {
            String reason = products.find(event.productId()).isPresent()
                    ? "Not enough stock"
                    : "Product " + event.productId() + " does not exist";
            outbox.add(Topics.STOCK_REJECTED, orderId, new StockRejected(UUID.randomUUID(), orderId, reason));
            log.info("orderId={} stock rejected: {}", orderId, reason);
        }
    }
}
