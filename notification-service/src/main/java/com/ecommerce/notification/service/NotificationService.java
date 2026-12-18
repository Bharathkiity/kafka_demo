package com.ecommerce.notification.service;

import com.ecommerce.notification.entity.NotificationLogEntity;
import com.ecommerce.notification.event.OrderEvent;
import com.ecommerce.notification.repository.NotificationLogRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class NotificationService {

    private final NotificationLogRepository repository;
    private final TransactionTemplate transactionTemplate;

    /**
     * Logs customer notifications across the full Saga lifecycle
     * (ORDER_CREATED, ORDER_CONFIRMED, ORDER_CANCELLED) idempotently by eventId.
     */
    public void sendOrderNotification(OrderEvent event, int partition, long offset) {
        if (repository.existsByEventId(event.eventId())) {
            log.warn("DUPLICATE EMAIL SKIPPED (idempotency hit): eventId={}, orderId={}",
                    event.eventId(), event.orderId());
            return;
        }

        String emailText = switch (event.eventType()) {
            case "ORDER_CONFIRMED" -> String.format(
                    "Order %s CONFIRMED! %d x %s (amount=$%s) is ready for shipping.",
                    event.orderId(), event.quantity(), event.productId(), event.amount());
            case "ORDER_CANCELLED" -> String.format(
                    "Order %s CANCELLED (%s). Any charged payment of $%s has been refunded.",
                    event.orderId(), event.reason(), event.amount());
            default -> String.format(
                    "Order %s received (%s): %d x %s (amount=$%s).",
                    event.orderId(), event.eventType(), event.quantity(), event.productId(), event.amount());
        };

        try {
            transactionTemplate.executeWithoutResult(tx -> {
                if (repository.existsByEventId(event.eventId())) {
                    return;
                }
                repository.save(NotificationLogEntity.builder()
                        .eventId(event.eventId())
                        .orderId(event.orderId())
                        .productId(event.productId())
                        .quantity(event.quantity())
                        .message(emailText)
                        .partitionId(partition)
                        .offsetValue(offset)
                        .sentAt(Instant.now())
                        .build());
            });
            log.info("EMAIL SENT -> {} [partition={}, offset={}]", emailText, partition, offset);
        } catch (DataIntegrityViolationException ex) {
            log.warn("CONCURRENT DUPLICATE EMAIL SKIPPED via unique eventId constraint: eventId={}",
                    event.eventId());
        }
    }

    public List<NotificationLogEntity> getAllNotifications() {
        return repository.findAll();
    }

    @Transactional
    public NotificationLogEntity sendTestNotification(String orderId, String message) {
        String resolvedOrderId = (orderId != null && !orderId.isBlank()) ? orderId : "ORD-TEST";
        String resolvedMessage = (message != null && !message.isBlank())
                ? message
                : "Test notification triggered via API for order " + resolvedOrderId;
        NotificationLogEntity saved = repository.save(NotificationLogEntity.builder()
                .eventId("TEST-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase())
                .orderId(resolvedOrderId)
                .productId("SYSTEM-TEST")
                .quantity(1)
                .message(resolvedMessage)
                .partitionId(0)
                .offsetValue(0L)
                .sentAt(Instant.now())
                .build());
        log.info("TEST NOTIFICATION SAVED -> orderId={}, message={}", resolvedOrderId, resolvedMessage);
        return saved;
    }
}
