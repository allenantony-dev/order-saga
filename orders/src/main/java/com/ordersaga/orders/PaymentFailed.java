package com.ordersaga.orders;

import java.util.UUID;

public record PaymentFailed(UUID eventId, UUID orderId, String reason) {
}
