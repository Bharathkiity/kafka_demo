package com.ecommerce.order.event;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Event consumed by OrderSagaOrchestrator from topic "payment-events".
 */
public record PaymentEvent(
        String eventId,
        String orderId,
        String paymentId,
        String productId,
        int quantity,
        BigDecimal amount,
        String status,
        String reason,
        Instant createdAt
) {
}
