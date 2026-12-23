package com.ordersaga.orders;

import java.util.UUID;

public record Order(UUID orderId, long customerId, long productId, int quantity, OrderStatus status) {
}
