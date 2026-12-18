package com.ecommerce.payment.event;

import java.math.BigDecimal;
import java.time.Instant;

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
