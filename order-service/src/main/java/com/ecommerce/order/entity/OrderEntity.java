package com.ecommerce.order.entity;

import jakarta.persistence.CascadeType;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.FetchType;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.NamedAttributeNode;
import jakarta.persistence.NamedEntityGraph;
import jakarta.persistence.OneToMany;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Order entity stored in order_db.orders.
 * Tracks Saga status transitions:
 * PAYMENT_PENDING -> INVENTORY_PENDING -> CONFIRMED
 * \-> CANCELLED (on payment failure OR stock failure compensation)
 */
@Entity
@Table(name = "orders", indexes = {
        @Index(name = "idx_orders_status_created", columnList = "status, created_at")
})
@NamedEntityGraph(name = "Order.withItems", attributeNodes = @NamedAttributeNode("items"))
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class OrderEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, unique = true, length = 64)
    private String orderId;

    @Column(nullable = false, length = 64)
    @Builder.Default
    private String userId = "guest";

    @Column(unique = true, length = 128)
    private String idempotencyKey;

    @Column(nullable = false, length = 64)
    private String eventId;

    @Column(nullable = false, length = 64)
    private String productId;

    @Column(nullable = false)
    private int quantity;

    @Column(nullable = false, precision = 12, scale = 2)
    private BigDecimal amount;

    @Column(nullable = false, length = 32)
    private String status;

    @Column(length = 255)
    private String failureReason;

    @Column(nullable = false, length = 32)
    private String publishStatus;

    @Column(length = 100)
    private String kafkaTopic;

    private Integer kafkaPartition;

    private Long kafkaOffset;

    @Column(nullable = false)
    private Instant createdAt;

    /**
     * Intentionally LAZY to demonstrate the N+1 query problem vs JOIN FETCH in
     * OrderController.
     */
    @OneToMany(mappedBy = "order", cascade = CascadeType.ALL, orphanRemoval = true, fetch = FetchType.LAZY)
    @Builder.Default
    private List<OrderItemEntity> items = new ArrayList<>();

    public void addItem(OrderItemEntity item) {
        items.add(item);
        item.setOrder(this);
    }
}
