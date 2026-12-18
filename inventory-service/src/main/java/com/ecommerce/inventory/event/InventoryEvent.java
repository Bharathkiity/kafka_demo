package com.ecommerce.inventory.event;

import java.time.Instant;

public record InventoryEvent(
        String eventId,
        String orderId,
        String productId,
        int quantity,
        String status,
        String reason,
        Instant createdAt
) {
}
