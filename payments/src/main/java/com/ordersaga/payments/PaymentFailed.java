package com.ordersaga.payments;

import java.util.UUID;

public record PaymentFailed(UUID eventId, UUID orderId, String reason) {
}
