package com.ecommerce.order.service;

import com.ecommerce.order.entity.OutboxEventEntity;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Background Outbox Relay (Polling Publisher).
 *
 * Every 1 second, reads PENDING rows from order_db.outbox_events and reliably publishes
 * them to Kafka using aggregateId (orderId) as the partition key.
 *
 * Why this beats calling kafkaTemplate.send() directly inside createOrder():
 * - If Kafka is down when the customer orders, outbox_events stays PENDING in MySQL
 *   and is automatically delivered when Kafka recovers — ZERO lost orders!
 * - If this service crashes AFTER sending to Kafka and BEFORE markSent(), it retries
 *   on restart (at-least-once delivery), and downstream consumers stay safe via idempotency.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class OutboxRelayScheduler {

    private final OutboxService outboxService;
    private final KafkaTemplate<String, String> kafkaTemplate;

    @Scheduled(fixedDelayString = "${app.outbox.poll-delay-ms:1000}")
    public void publishPendingOutboxEvents() {
        List<OutboxEventEntity> pending = outboxService.findPendingBatch();
        if (pending.isEmpty()) {
            return;
        }

        for (OutboxEventEntity event : pending) {
            try {
                SendResult<String, String> result = kafkaTemplate
                        .send(event.getTopic(), event.getAggregateId(), event.getPayload())
                        .get(5, TimeUnit.SECONDS);

                var metadata = result.getRecordMetadata();
                outboxService.markSent(
                        event.getId(),
                        event.getAggregateId(),
                        event.getEventType(),
                        metadata.topic(),
                        metadata.partition(),
                        metadata.offset()
                );

                log.info("OUTBOX RELAY PUBLISHED -> eventType={}, orderId={}, topic={}, partition={}, offset={}",
                        event.getEventType(), event.getAggregateId(),
                        metadata.topic(), metadata.partition(), metadata.offset());
            } catch (Exception ex) {
                log.error("OUTBOX RELAY FAILED (will retry) -> outboxId={}, orderId={}, error={}",
                        event.getId(), event.getAggregateId(), ex.getMessage());
                outboxService.markRetryFailure(event.getId(), ex.getMessage());
            }
        }
    }
}
