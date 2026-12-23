package com.ordersaga.orders;

import java.util.UUID;

public record StockReserved(UUID eventId, UUID orderId) {
}
