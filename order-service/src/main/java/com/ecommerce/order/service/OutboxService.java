package com.ecommerce.order.service;

import com.ecommerce.order.entity.OutboxEventEntity;
import com.ecommerce.order.event.OrderEvent;
import com.ecommerce.order.repository.OrderRepository;
import com.ecommerce.order.repository.OutboxEventRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

/**
 * Manages the Transactional Outbox table (order_db.outbox_events).
 *
 * Key architecture rule:
 * - enqueueEvent() uses Propagation.MANDATORY/REQUIRED so it executes INSIDE the same
 *   MySQL transaction as the Order update. Either BOTH commit or BOTH roll back!
 * - markSent() / markRetry() run in their own short transactions after Kafka I/O completes.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class OutboxService {

    private final OutboxEventRepository outboxRepository;
    private final OrderRepository orderRepository;
    private final ObjectMapper objectMapper;

    @Transactional(propagation = Propagation.REQUIRED)
    public OutboxEventEntity enqueueEvent(String topic, OrderEvent event) {
        try {
            String json = objectMapper.writeValueAsString(event);
            OutboxEventEntity saved = outboxRepository.save(OutboxEventEntity.builder()
                    .eventId(event.eventId())
                    .aggregateId(event.orderId())
                    .topic(topic)
                    .eventType(event.eventType())
                    .payload(json)
                    .status("PENDING")
                    .retryCount(0)
                    .createdAt(Instant.now())
                    .build());
            log.debug("Enqueued Outbox row id={}, eventType={}, orderId={}, topic={}",
                    saved.getId(), event.eventType(), event.orderId(), topic);
            return saved;
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize OrderEvent to JSON", ex);
        }
    }

    @Transactional(readOnly = true)
    public List<OutboxEventEntity> findPendingBatch() {
        return outboxRepository.findTop50ByStatusOrderByIdAsc("PENDING");
    }

    @Transactional(readOnly = true)
    public List<OutboxEventEntity> findAllOutboxEvents() {
        return outboxRepository.findAll();
    }

    @Transactional
    public void markSent(Long outboxId, String orderId, String eventType, String topic, int partition, long offset) {
        outboxRepository.findById(outboxId).ifPresent(row -> {
            row.setStatus("SENT");
            row.setSentAt(Instant.now());
            row.setLastError(null);
            outboxRepository.save(row);
        });

        // Update orders publish metadata for the initial ORDER_CREATED event
        if ("ORDER_CREATED".equals(eventType)) {
            orderRepository.updateKafkaPublishResult(orderId, "PUBLISHED", topic, partition, offset);
        }
    }

    @Transactional
    public void markRetryFailure(Long outboxId, String errorMessage) {
        outboxRepository.findById(outboxId).ifPresent(row -> {
            int nextCount = row.getRetryCount() + 1;
            row.setRetryCount(nextCount);
            row.setLastError(errorMessage);
            if (nextCount >= 20) {
                row.setStatus("FAILED");
            }
            outboxRepository.save(row);
        });
    }
}
