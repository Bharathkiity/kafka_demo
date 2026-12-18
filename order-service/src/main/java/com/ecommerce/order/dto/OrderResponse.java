package com.ecommerce.order.dto;

import com.ecommerce.order.entity.OrderEntity;

import java.math.BigDecimal;
import java.time.Instant;

public record OrderResponse(
        String orderId,
        String userId,
        String eventId,
        String productId,
        int quantity,
        BigDecimal amount,
        String status,
        String failureReason,
        String publishStatus,
        String kafkaTopic,
        Integer kafkaPartition,
        Long kafkaOffset,
        Instant createdAt,
        String note
) {
    public static OrderResponse from(OrderEntity entity, String note) {
        return new OrderResponse(
                entity.getOrderId(),
                entity.getUserId(),
                entity.getEventId(),
                entity.getProductId(),
                entity.getQuantity(),
                entity.getAmount(),
                entity.getStatus(),
                entity.getFailureReason(),
                entity.getPublishStatus(),
                entity.getKafkaTopic(),
                entity.getKafkaPartition(),
                entity.getKafkaOffset(),
                entity.getCreatedAt(),
                note
        );
    }
}
