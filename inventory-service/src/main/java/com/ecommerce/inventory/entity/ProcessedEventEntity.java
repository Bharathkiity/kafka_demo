package com.ecommerce.inventory.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;

/**
 * Idempotency log stored in inventory_db.processed_events.
 *
 * Why does this table exist?
 * Kafka gives "at-least-once" delivery by default. If this consumer commits the MySQL
 * stock deduction and crashes right before ack.acknowledge(), Kafka will redeliver
 * the exact same message on restart.
 * By inserting eventId into processed_events inside the SAME @Transactional boundary
 * as the stock update, duplicate deliveries are safely detected and skipped!
 */
@Entity
@Table(name = "processed_events")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ProcessedEventEntity {

    @Id
    @Column(length = 64)
    private String eventId;

    @Column(nullable = false, length = 64)
    private String orderId;

    @Column(nullable = false, length = 64)
    private String productId;

    @Column(nullable = false)
    private int quantity;

    @Column(length = 24)
    @Builder.Default
    private String action = "RESERVED";

    @Column(nullable = false)
    private int partitionId;

    @Column(nullable = false)
    private long offsetValue;

    @Column(nullable = false)
    private Instant processedAt;
}
