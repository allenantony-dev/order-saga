package com.ordersaga.orders;

import java.util.Optional;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final OrderRepository orders;

    public OrderService(OrderRepository orders) {
        this.orders = orders;
    }

    public Order place(String idempotencyKey, long customerId, long productId, int quantity) {
        Optional<Order> created =
                orders.create(UUID.randomUUID(), idempotencyKey, customerId, productId, quantity);
        if (created.isPresent()) {
            log.info("orderId={} accepted", created.get().orderId());
            return created.get();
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
