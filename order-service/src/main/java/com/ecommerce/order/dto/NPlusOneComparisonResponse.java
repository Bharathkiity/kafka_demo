package com.ecommerce.order.dto;

import java.math.BigDecimal;
import java.util.List;

/**
 * Response DTO comparing N+1 lazy loading vs JOIN FETCH optimization.
 */
public record NPlusOneComparisonResponse(
        String queryPattern,
        int ordersCount,
        int totalItemsCount,
        long sqlQueriesExecuted,
        long durationMs,
        List<OrderSummary> orders
) {
    public record OrderSummary(
            String orderId,
            String status,
            BigDecimal amount,
            int itemCount
    ) {
    }
}
