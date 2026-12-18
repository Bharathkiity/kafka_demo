package com.ecommerce.notification.event;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.math.BigDecimal;
import java.time.Instant;

@JsonIgnoreProperties(ignoreUnknown = true)
public record OrderEvent(
        String eventId,
        String orderId,
        String userId,
        String productId,
        int quantity,
        BigDecimal amount,
        String eventType,
        String reason,
        Instant createdAt
) {
    public OrderEvent(String eventId, String orderId, String productId, int quantity,
                      BigDecimal amount, String eventType, String reason, Instant createdAt) {
        this(eventId, orderId, "guest", productId, quantity, amount, eventType, reason, createdAt);
    }
}
