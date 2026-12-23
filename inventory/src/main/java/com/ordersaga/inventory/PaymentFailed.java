package com.ordersaga.inventory;

import java.util.UUID;

public record PaymentFailed(UUID eventId, UUID orderId) {
}
