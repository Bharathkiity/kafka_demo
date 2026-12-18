package com.ecommerce.order.event;

import java.time.Instant;

/**
 * Event consumed by OrderSagaOrchestrator from topic "inventory-events".
 */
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
