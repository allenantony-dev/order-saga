package com.ordersaga.inventory;

import java.util.UUID;

public record StockRejected(UUID eventId, UUID orderId, String reason) {
}
