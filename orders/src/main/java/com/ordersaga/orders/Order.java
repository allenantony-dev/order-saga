package com.ordersaga.orders;

import java.util.UUID;

/** The reason is set only when the order is rejected or cancelled. */
public record Order(UUID orderId, long customerId, long productId, int quantity, OrderStatus status,
        String reason) {
}
