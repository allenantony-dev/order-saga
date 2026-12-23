package com.ordersaga.payments;

import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

@Component
public class StockReservedListener {

    private static final Logger log = LoggerFactory.getLogger(StockReservedListener.class);

    private final ProcessedEvents processedEvents;
    private final PaymentRepository payments;
    private final WalletRepository wallets;
    private final Outbox outbox;
    private final ObjectMapper json;

    public StockReservedListener(ProcessedEvents processedEvents, PaymentRepository payments,
            WalletRepository wallets, Outbox outbox, ObjectMapper json) {
        this.processedEvents = processedEvents;
        this.payments = payments;
        this.wallets = wallets;
        this.outbox = outbox;
        this.json = json;
    }

    @KafkaListener(topics = Topics.STOCK_RESERVED)
    @Transactional
    public void onStockReserved(String payload) {
        StockReserved event = json.readValue(payload, StockReserved.class);
        UUID orderId = event.orderId();
        if (!processedEvents.add(event.eventId())) {
            log.info("orderId={} duplicate StockReserved ignored", orderId);
            return;
        }
        if (!payments.create(orderId, event.customerId(), event.totalAmount())) {
            log.warn("orderId={} already has a payment, StockReserved ignored", orderId);
            return;
        }

        if (wallets.charge(event.customerId(), event.totalAmount())) {
            outbox.add(Topics.PAYMENT_COMPLETED, orderId, new PaymentCompleted(UUID.randomUUID(), orderId));
            log.info("orderId={} charged {} paise to customer {}", orderId, event.totalAmount(), event.customerId());
        } else {
            String reason = wallets.find(event.customerId()).isPresent()
                    ? "Not enough money in the wallet"
                    : "Customer " + event.customerId() + " has no wallet";
            payments.fail(orderId, reason);
            outbox.add(Topics.PAYMENT_FAILED, orderId, new PaymentFailed(UUID.randomUUID(), orderId, reason));
            log.info("orderId={} payment failed: {}", orderId, reason);
        }
    }
}
