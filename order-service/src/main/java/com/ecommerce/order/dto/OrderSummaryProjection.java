package com.ecommerce.order.dto;

import java.math.BigDecimal;

/**
 * Lightweight read-only DTO populated directly via JPQL constructor projection.
 * Skips Hibernate Entity hydration & dirty tracking completely (lowest RAM & 1 SQL query!).
 */
public record OrderSummaryProjection(
        String orderId,
        String status,
        BigDecimal amount,
        long itemCount
) {
}
