package com.ecommerce.inventory.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;

/**
 * Audit table for records routed to the Dead Letter Topic (order-events.DLT).
 * Makes DLT inspection effortless via Postman (GET /api/inventory/failed-events) or MySQL.
 */
@Entity
@Table(name = "failed_events")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class FailedEventEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(length = 128)
    private String messageKey;

    @Column(columnDefinition = "TEXT")
    private String rawPayload;

    @Column(length = 128)
    private String originalTopic;

    private Integer originalPartition;

    private Long originalOffset;

    @Column(length = 255)
    private String exceptionClass;

    @Column(columnDefinition = "TEXT")
    private String errorMessage;

    @Column(nullable = false)
    private Instant failedAt;
}
