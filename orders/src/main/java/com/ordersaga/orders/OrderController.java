package com.ordersaga.orders;

import java.net.URI;
import java.util.UUID;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
public class OrderController {

    private static final int MAX_KEY_LENGTH = 255;

    private final OrderService service;
    private final OrderRepository orders;

    public OrderController(OrderService service, OrderRepository orders) {
        this.service = service;
        this.orders = orders;
    }

    public record PlaceOrderRequest(
            @NotNull @Positive Long customerId,
            @NotNull @Positive Long productId,
            @NotNull @Positive Integer quantity) {
    }

    @PostMapping("/orders")
    public ResponseEntity<Order> place(
            @RequestHeader(name = "Idempotency-Key", required = false) String idempotencyKey,
            @Valid @RequestBody PlaceOrderRequest request) {
        if (idempotencyKey != null && (idempotencyKey.isBlank() || idempotencyKey.length() > MAX_KEY_LENGTH)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "Idempotency-Key must be 1 to " + MAX_KEY_LENGTH + " characters and not blank");
        }
        Order order = service.place(idempotencyKey, request.customerId(), request.productId(), request.quantity());
        return ResponseEntity.accepted().location(URI.create("/orders/" + order.orderId())).body(order);
    }

    @GetMapping("/orders/{orderId}")
    public Order get(@PathVariable UUID orderId) {
        return orders.find(orderId).orElseThrow(() -> new ResponseStatusException(
                HttpStatus.NOT_FOUND, "Order " + orderId + " does not exist"));
    }
}
