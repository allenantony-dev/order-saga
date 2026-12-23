package com.ordersaga.payments;

import java.util.UUID;

public record PaymentCompleted(UUID eventId, UUID orderId) {
}
