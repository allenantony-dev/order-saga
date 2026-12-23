package com.ordersaga.inventory;

import java.util.UUID;

public record OrderCreated(UUID eventId, UUID orderId, long customerId, long productId, int quantity) {
}
