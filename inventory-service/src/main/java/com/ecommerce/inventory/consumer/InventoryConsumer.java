package com.ecommerce.inventory.consumer;

import com.ecommerce.inventory.entity.FailedEventEntity;
import com.ecommerce.inventory.event.OrderEvent;
import com.ecommerce.inventory.exception.InsufficientStockException;
import com.ecommerce.inventory.service.InventoryService;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.DltStrategy;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;

/**
 * Inventory Kafka Consumer with:
 * 1. Saga Stock Reservation + InsufficientStock business compensation (STOCK_FAILED).
 * 2. Non-Blocking Retry Topics (@RetryableTopic):
 *    inventory-commands -> -retry-0 -> -retry-1 -> -retry-2 -> -dlt
 * 3. Instant poison-pill forwarding to DLT for malformed JSON (IllegalArgumentException excluded from retries).
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class InventoryConsumer {

    private final InventoryService inventoryService;
    private final ObjectMapper objectMapper;

    @RetryableTopic(
            attempts = "4", // 1 initial attempt + 3 non-blocking retry topics -> DLT
            numPartitions = "3",
            backoff = @Backoff(
                    delayExpression = "${app.kafka.retry.initial-delay-ms:2000}",
                    multiplierExpression = "${app.kafka.retry.multiplier:2.0}"
            ),
            exclude = {IllegalArgumentException.class},
            autoCreateTopics = "true",
            topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE,
            dltStrategy = DltStrategy.FAIL_ON_ERROR,
            kafkaTemplate = "retryableTopicKafkaTemplate"
    )
    @KafkaListener(
            topics = "${app.kafka.topic.inventory-commands}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(
            String rawJson,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment) throws Exception {

        OrderEvent event = parseOrderEvent(rawJson);

        log.info("CONSUMED command -> topic={}, partition={}, offset={}, eventType={}, orderId={}, productId={}",
                topic, partition, offset, event.eventType(), event.orderId(), event.productId());

        try {
            if ("RELEASE_STOCK".equalsIgnoreCase(event.eventType())) {
                inventoryService.processReleaseStock(event, partition, offset);
            } else {
                inventoryService.processReserveStock(event, partition, offset);
            }
        } catch (InsufficientStockException ex) {
            // Business failure (out of stock) -> DO NOT send to DLT or waste retries;
            // emit STOCK_FAILED so Saga Orchestrator cancels order & refunds payment!
            log.warn("Business rejection for orderId={}: {}", event.orderId(), ex.getMessage());
            inventoryService.publishStockFailed(event, ex.getMessage());
        }

        // Commit offset ONLY after DB transaction / Saga failure publish completes
        acknowledgment.acknowledge();
    }

    private OrderEvent parseOrderEvent(String rawJson) {
        if (rawJson == null || rawJson.isBlank()) {
            throw new IllegalArgumentException("Empty payload received on inventory-commands");
        }
        try {
            return objectMapper.readValue(rawJson, OrderEvent.class);
        } catch (JsonProcessingException ex) {
            // Excluded from retries -> routes straight to inventory-commands-dlt!
            throw new IllegalArgumentException("Malformed JSON payload: " + ex.getOriginalMessage(), ex);
        }
    }

    /**
     * Handles both:
     * - Transient errors that exhausted all retry topics (inventory-commands-retry-0 -> -1 -> -2)
     * - Poison-pill malformed JSON payloads forwarded immediately to inventory-commands-dlt
     */
    @DltHandler
    public void handleDlt(
            ConsumerRecord<String, String> record,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String dltTopic,
            Acknowledgment acknowledgment) {

        String originalTopic = firstHeaderString(record,
                KafkaHeaders.DLT_ORIGINAL_TOPIC, KafkaHeaders.ORIGINAL_TOPIC);
        Integer originalPartition = firstHeaderInt(record,
                KafkaHeaders.DLT_ORIGINAL_PARTITION, KafkaHeaders.ORIGINAL_PARTITION);
        Long originalOffset = firstHeaderLong(record,
                KafkaHeaders.DLT_ORIGINAL_OFFSET, KafkaHeaders.ORIGINAL_OFFSET);
        String exceptionClass = firstHeaderString(record,
                KafkaHeaders.DLT_EXCEPTION_CAUSE_FQCN, KafkaHeaders.DLT_EXCEPTION_FQCN,
                KafkaHeaders.EXCEPTION_CAUSE_FQCN, KafkaHeaders.EXCEPTION_FQCN);
        String errorMessage = firstHeaderString(record,
                KafkaHeaders.DLT_EXCEPTION_MESSAGE, KafkaHeaders.EXCEPTION_MESSAGE);

        log.error("FINAL DLT HANDLED -> dltTopic={}, key={}, origTopic={}, origPartition={}, origOffset={}, ex={}, msg={}",
                dltTopic, record.key(), originalTopic, originalPartition, originalOffset, exceptionClass, errorMessage);

        inventoryService.recordFailedEvent(FailedEventEntity.builder()
                .messageKey(record.key())
                .rawPayload(record.value())
                .originalTopic(originalTopic != null ? originalTopic : dltTopic)
                .originalPartition(originalPartition)
                .originalOffset(originalOffset)
                .exceptionClass(exceptionClass)
                .errorMessage(errorMessage != null ? errorMessage : "Moved to DLT topic " + dltTopic)
                .failedAt(Instant.now())
                .build());

        acknowledgment.acknowledge();
    }

    private String firstHeaderString(ConsumerRecord<?, ?> record, String... headerNames) {
        for (String name : headerNames) {
            org.apache.kafka.common.header.Header header = record.headers().lastHeader(name);
            if (header != null && header.value() != null) {
                return new String(header.value(), StandardCharsets.UTF_8);
            }
        }
        return null;
    }

    private Integer firstHeaderInt(ConsumerRecord<?, ?> record, String... headerNames) {
        for (String name : headerNames) {
            org.apache.kafka.common.header.Header header = record.headers().lastHeader(name);
            if (header != null && header.value() != null && header.value().length == Integer.BYTES) {
                return ByteBuffer.wrap(header.value()).getInt();
            }
        }
        return null;
    }

    private Long firstHeaderLong(ConsumerRecord<?, ?> record, String... headerNames) {
        for (String name : headerNames) {
            org.apache.kafka.common.header.Header header = record.headers().lastHeader(name);
            if (header != null && header.value() != null && header.value().length == Long.BYTES) {
                return ByteBuffer.wrap(header.value()).getLong();
            }
        }
        return null;
    }
}
