package com.ordersaga.inventory;

import java.util.UUID;

/** The total is in paise. */
public record StockReserved(UUID eventId, UUID orderId, long customerId, long totalAmount) {
}
