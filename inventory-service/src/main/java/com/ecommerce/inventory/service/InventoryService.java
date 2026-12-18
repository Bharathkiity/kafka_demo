package com.ecommerce.inventory.service;

import com.ecommerce.inventory.entity.FailedEventEntity;
import com.ecommerce.inventory.entity.InventoryEntity;
import com.ecommerce.inventory.entity.ProcessedEventEntity;
import com.ecommerce.inventory.event.InventoryEvent;
import com.ecommerce.inventory.event.OrderEvent;
import com.ecommerce.inventory.exception.InsufficientStockException;
import com.ecommerce.inventory.exception.TransientInventoryException;
import com.ecommerce.inventory.repository.FailedEventRepository;
import com.ecommerce.inventory.repository.InventoryRepository;
import com.ecommerce.inventory.repository.ProcessedEventRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class InventoryService {

    private final InventoryRepository inventoryRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final FailedEventRepository failedEventRepository;
    private final ProductCatalogService catalogService;
    private final ObjectMapper objectMapper;
    private final TransactionTemplate transactionTemplate;

    @Qualifier("retryableTopicKafkaTemplate")
    private final KafkaTemplate<String, String> kafkaTemplate;

    @Value("${app.kafka.topic.inventory-events}")
    private String inventoryEventsTopic;

    /**
     * Saga Step 3: Reserve stock idempotently inside ONE MySQL transaction, commit DB FIRST,
     * evict Redis cache, and THEN publish STOCK_RESERVED to inventory-events.
     */
    public void processReserveStock(OrderEvent event, int partition, long offset) throws Exception {
        if ("RETRY-DEMO".equalsIgnoreCase(event.productId())) {
            throw new TransientInventoryException(
                    "Simulated transient warehouse failure for orderId=" + event.orderId());
        }

        Boolean reserved;
        try {
            reserved = transactionTemplate.execute(tx -> {
                if (processedEventRepository.existsById(event.eventId())) {
                    log.warn("DUPLICATE EVENT SKIPPED (idempotency hit): eventId={}, orderId={}, partition={}, offset={}",
                            event.eventId(), event.orderId(), partition, offset);
                    return Boolean.FALSE;
                }

                int updatedRows = inventoryRepository.reduceStock(event.productId(), event.quantity(), Instant.now());
                if (updatedRows == 0) {
                    throw new InsufficientStockException(
                            "Insufficient stock or unknown productId=" + event.productId()
                                    + " for orderId=" + event.orderId()
                                    + ", requestedQty=" + event.quantity());
                }

                processedEventRepository.save(ProcessedEventEntity.builder()
                        .eventId(event.eventId())
                        .orderId(event.orderId())
                        .productId(event.productId())
                        .quantity(event.quantity())
                        .action("RESERVED")
                        .partitionId(partition)
                        .offsetValue(offset)
                        .processedAt(Instant.now())
                        .build());
                return Boolean.TRUE;
            });
        } catch (DataIntegrityViolationException ex) {
            log.warn("CONCURRENT DUPLICATE EVENT SKIPPED via processed_events PK: eventId={}, orderId={}",
                    event.eventId(), event.orderId());
            return;
        }

        if (!Boolean.TRUE.equals(reserved)) {
            return;
        }

        // Prevent stale quantity in Redis Cache-Aside catalog
        catalogService.evictProductCache(event.productId());

        publishInventoryEvent(new InventoryEvent(
                "EVT-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase(),
                event.orderId(),
                event.productId(),
                event.quantity(),
                "STOCK_RESERVED",
                null,
                Instant.now()
        ));

        log.info("Stock reduced & STOCK_RESERVED published -> productId={}, deductedQty={}, orderId={}",
                event.productId(), event.quantity(), event.orderId());
    }

    /**
     * Symmetric Saga Compensation: releases previously reserved stock when a CONFIRMED order is cancelled.
     */
    public void processReleaseStock(OrderEvent event, int partition, long offset) {
        Boolean released;
        try {
            released = transactionTemplate.execute(tx -> {
                if (processedEventRepository.existsById(event.eventId())) {
                    log.warn("DUPLICATE RELEASE EVENT SKIPPED: eventId={}, orderId={}",
                            event.eventId(), event.orderId());
                    return Boolean.FALSE;
                }
                if (!processedEventRepository.existsByOrderIdAndAction(event.orderId(), "RESERVED")
                        || processedEventRepository.existsByOrderIdAndAction(event.orderId(), "RELEASED")) {
                    log.info("No reserved stock to release (or already released) for orderId={}", event.orderId());
                    return Boolean.FALSE;
                }

                inventoryRepository.releaseStock(event.productId(), event.quantity(), Instant.now());
                processedEventRepository.save(ProcessedEventEntity.builder()
                        .eventId(event.eventId())
                        .orderId(event.orderId())
                        .productId(event.productId())
                        .quantity(event.quantity())
                        .action("RELEASED")
                        .partitionId(partition)
                        .offsetValue(offset)
                        .processedAt(Instant.now())
                        .build());
                return Boolean.TRUE;
            });
        } catch (DataIntegrityViolationException ex) {
            log.warn("CONCURRENT DUPLICATE RELEASE SKIPPED via processed_events PK: eventId={}", event.eventId());
            return;
        }

        if (Boolean.TRUE.equals(released)) {
            catalogService.evictProductCache(event.productId());
            log.warn("SAGA STOCK COMPENSATION RELEASED -> productId={}, restoredQty={}, orderId={}",
                    event.productId(), event.quantity(), event.orderId());
        }
    }

    public void publishStockFailed(OrderEvent event, String reason) throws Exception {
        publishInventoryEvent(new InventoryEvent(
                "EVT-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase(),
                event.orderId(),
                event.productId(),
                event.quantity(),
                "STOCK_FAILED",
                reason,
                Instant.now()
        ));
        log.warn("Published STOCK_FAILED (Saga compensation trigger) -> orderId={}, reason={}",
                event.orderId(), reason);
    }

    private void publishInventoryEvent(InventoryEvent event) throws Exception {
        String json = objectMapper.writeValueAsString(event);
        kafkaTemplate.send(inventoryEventsTopic, event.orderId(), json).get();
    }

    @Transactional
    public void recordFailedEvent(FailedEventEntity failedEvent) {
        failedEventRepository.save(failedEvent);
    }

    public List<InventoryEntity> getAllInventory() {
        return inventoryRepository.findAll();
    }

    public InventoryEntity getInventoryByProductId(String productId) {
        return inventoryRepository.findByProductId(productId)
                .orElseThrow(() -> new NoSuchElementException("Product not found: " + productId));
    }

    public List<ProcessedEventEntity> getProcessedEvents() {
        return processedEventRepository.findAll();
    }

    public List<FailedEventEntity> getFailedEvents() {
        return failedEventRepository.findAll();
    }

    @Transactional
    public List<InventoryEntity> resetDefaultStock() {
        resetProduct("LAPTOP-101", "Pro Gaming Laptop 16\"", new BigDecimal("1000.00"), 100);
        resetProduct("MOUSE-202", "Wireless Ergonomic Mouse", new BigDecimal("25.00"), 50);
        resetProduct("KEYBOARD-303", "Mechanical Keyboard RGB", new BigDecimal("80.00"), 30);
        resetProduct("MONITOR-404", "4K UltraSharp Monitor 27\"", new BigDecimal("450.00"), 20);
        resetProduct("HEADSET-505", "Noise Cancelling Headset", new BigDecimal("150.00"), 40);
        return inventoryRepository.findAll();
    }

    private void resetProduct(String productId, String name, BigDecimal price, int quantity) {
        InventoryEntity item = inventoryRepository.findByProductId(productId)
                .orElseGet(() -> InventoryEntity.builder()
                        .productId(productId)
                        .productName(name)
                        .price(price)
                        .build());
        item.setPrice(price);
        item.setQuantity(quantity);
        item.setUpdatedAt(Instant.now());
        inventoryRepository.save(item);
        catalogService.evictProductCache(productId);
    }
}
