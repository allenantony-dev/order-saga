package com.ordersaga.orders;

import java.util.Optional;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final OrderRepository orders;
    private final Outbox outbox;

    public OrderService(OrderRepository orders, Outbox outbox) {
        this.orders = orders;
        this.outbox = outbox;
    }

    /** Saves the order and its OrderCreated event in one transaction, so neither exists without the other. */
    @Transactional
    public Order place(String idempotencyKey, long customerId, long productId, int quantity) {
        Optional<Order> created =
                orders.create(UUID.randomUUID(), idempotencyKey, customerId, productId, quantity);
        if (created.isPresent()) {
            Order order = created.get();
            outbox.add(Topics.ORDER_CREATED, order.orderId(),
                    new OrderCreated(UUID.randomUUID(), order.orderId(), customerId, productId, quantity));
            log.info("orderId={} accepted", order.orderId());
            return order;
        }

        Order original = orders.findByIdempotencyKey(idempotencyKey).orElseThrow();
        if (original.customerId() != customerId || original.productId() != productId
                || original.quantity() != quantity) {
            throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_CONTENT,
                    "This Idempotency-Key was already used for a different order");
        }
        log.info("orderId={} returned for a repeated idempotency key", original.orderId());
        return original;
    }
}
