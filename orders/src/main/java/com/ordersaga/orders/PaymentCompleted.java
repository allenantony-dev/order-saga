package com.ordersaga.orders;

import java.util.UUID;

public record PaymentCompleted(UUID eventId, UUID orderId) {
}
