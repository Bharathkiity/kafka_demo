package com.ecommerce.order.saga;

import com.ecommerce.order.entity.OrderEntity;
import com.ecommerce.order.event.InventoryEvent;
import com.ecommerce.order.event.OrderEvent;
import com.ecommerce.order.event.PaymentEvent;
import com.ecommerce.order.repository.OrderRepository;
import com.ecommerce.order.service.OutboxService;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;

/**
 * Saga Orchestrator inside Order Service.
 *
 * Coordinates the distributed transaction across Order -> Payment -> Inventory:
 * 1. PAYMENT_COMPLETED -> moves Order to INVENTORY_PENDING & sends RESERVE_STOCK to inventory-commands.
 * 2. PAYMENT_FAILED    -> moves Order to CANCELLED & sends ORDER_CANCELLED to order-events.
 * 3. STOCK_RESERVED    -> moves Order to CONFIRMED & sends ORDER_CONFIRMED to order-events.
 * 4. STOCK_FAILED      -> moves Order to CANCELLED & sends ORDER_CANCELLED to order-events
 *                         (which triggers Payment Service to REFUND the customer — Saga Compensation!).
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class OrderSagaOrchestrator {

    private final OrderRepository orderRepository;
    private final OutboxService outboxService;
    private final ObjectMapper objectMapper;

    @Value("${app.kafka.topic.order-events}")
    private String orderEventsTopic;

    @Value("${app.kafka.topic.inventory-commands}")
    private String inventoryCommandsTopic;

    @KafkaListener(topics = "${app.kafka.topic.payment-events}", groupId = "${spring.kafka.consumer.group-id}")
    @Transactional(rollbackFor = Exception.class)
    public void onPaymentEvent(String rawJson, Acknowledgment ack) throws Exception {
        PaymentEvent event = objectMapper.readValue(rawJson, PaymentEvent.class);
        log.info("SAGA received PaymentEvent -> orderId={}, status={}, paymentId={}",
                event.orderId(), event.status(), event.paymentId());

        if ("PAYMENT_REFUNDED".equals(event.status())) {
            // Compensation confirmation log — order is already CANCELLED
            ack.acknowledge();
            return;
        }

        OrderEntity order = orderRepository.findByOrderId(event.orderId()).orElse(null);
        if (order == null || !"PAYMENT_PENDING".equals(order.getStatus())) {
            log.warn("SAGA ignoring PaymentEvent for orderId={} (currentStatus={})",
                    event.orderId(), order == null ? "NOT_FOUND" : order.getStatus());
            ack.acknowledge();
            return;
        }

        if ("PAYMENT_COMPLETED".equals(event.status())) {
            order.setStatus("INVENTORY_PENDING");
            orderRepository.save(order);

            outboxService.enqueueEvent(inventoryCommandsTopic, new OrderEvent(
                    newEventId(),
                    order.getOrderId(),
                    order.getUserId(),
                    order.getProductId(),
                    order.getQuantity(),
                    order.getAmount(),
                    "RESERVE_STOCK",
                    null,
                    Instant.now()
            ));
            log.info("SAGA STEP 2 -> Payment succeeded for orderId={}; queued RESERVE_STOCK via Outbox",
                    order.getOrderId());
        } else if ("PAYMENT_FAILED".equals(event.status())) {
            order.setStatus("CANCELLED");
            order.setFailureReason(event.reason());
            orderRepository.save(order);

            outboxService.enqueueEvent(orderEventsTopic, new OrderEvent(
                    newEventId(),
                    order.getOrderId(),
                    order.getUserId(),
                    order.getProductId(),
                    order.getQuantity(),
                    order.getAmount(),
                    "ORDER_CANCELLED",
                    event.reason(),
                    Instant.now()
            ));
            log.warn("SAGA COMPENSATE -> Payment failed for orderId={}; marked CANCELLED (reason={})",
                    order.getOrderId(), event.reason());
        }

        ack.acknowledge();
    }

    @KafkaListener(topics = "${app.kafka.topic.inventory-events}", groupId = "${spring.kafka.consumer.group-id}")
    @Transactional(rollbackFor = Exception.class)
    public void onInventoryEvent(String rawJson, Acknowledgment ack) throws Exception {
        InventoryEvent event = objectMapper.readValue(rawJson, InventoryEvent.class);
        log.info("SAGA received InventoryEvent -> orderId={}, status={}, reason={}",
                event.orderId(), event.status(), event.reason());

        OrderEntity order = orderRepository.findByOrderId(event.orderId()).orElse(null);
        if (order == null || !"INVENTORY_PENDING".equals(order.getStatus())) {
            log.warn("SAGA ignoring InventoryEvent for orderId={} (currentStatus={})",
                    event.orderId(), order == null ? "NOT_FOUND" : order.getStatus());
            ack.acknowledge();
            return;
        }

        if ("STOCK_RESERVED".equals(event.status())) {
            order.setStatus("CONFIRMED");
            orderRepository.save(order);

            outboxService.enqueueEvent(orderEventsTopic, new OrderEvent(
                    newEventId(),
                    order.getOrderId(),
                    order.getUserId(),
                    order.getProductId(),
                    order.getQuantity(),
                    order.getAmount(),
                    "ORDER_CONFIRMED",
                    null,
                    Instant.now()
            ));
            log.info("SAGA COMPLETED -> Order CONFIRMED for orderId={}", order.getOrderId());
        } else if ("STOCK_FAILED".equals(event.status())) {
            order.setStatus("CANCELLED");
            order.setFailureReason(event.reason());
            orderRepository.save(order);

            outboxService.enqueueEvent(orderEventsTopic, new OrderEvent(
                    newEventId(),
                    order.getOrderId(),
                    order.getUserId(),
                    order.getProductId(),
                    order.getQuantity(),
                    order.getAmount(),
                    "ORDER_CANCELLED",
                    event.reason(),
                    Instant.now()
            ));
            log.warn("SAGA COMPENSATE -> Stock insufficient for orderId={}; emitted ORDER_CANCELLED to trigger Payment REFUND!",
                    order.getOrderId());
        }

        ack.acknowledge();
    }

    private String newEventId() {
        return "EVT-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
    }
}
