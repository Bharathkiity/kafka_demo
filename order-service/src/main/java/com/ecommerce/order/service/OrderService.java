package com.ecommerce.order.service;

import com.ecommerce.order.config.SqlQueryCounter;
import com.ecommerce.order.dto.CreateOrderRequest;
import com.ecommerce.order.dto.NPlusOneComparisonResponse;
import com.ecommerce.order.dto.OrderResponse;
import com.ecommerce.order.dto.OrderSummaryProjection;
import com.ecommerce.order.entity.OrderEntity;
import com.ecommerce.order.entity.OrderItemEntity;
import com.ecommerce.order.entity.OutboxEventEntity;
import com.ecommerce.order.event.OrderEvent;
import com.ecommerce.order.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class OrderService {

        private static final Set<String> ALLOWED_STATUSES = Set.of(
                        "PAYMENT_PENDING", "INVENTORY_PENDING", "CONFIRMED", "CANCELLED");

        private static final Map<String, BigDecimal> DEFAULT_PRICES = Map.of(
                        "LAPTOP-101", new BigDecimal("1000.00"),
                        "MOUSE-202", new BigDecimal("25.00"),
                        "KEYBOARD-303", new BigDecimal("80.00"),
                        "MONITOR-404", new BigDecimal("450.00"),
                        "HEADSET-505", new BigDecimal("150.00"));

        private final OrderRepository orderRepository;
        private final OutboxService outboxService;
        private final KafkaTemplate<String, String> kafkaTemplate;
        private final SqlQueryCounter sqlQueryCounter;

        @Value("${app.kafka.topic.order-events}")
        private String orderEventsTopic;

        @Value("${app.kafka.topic.inventory-commands}")
        private String inventoryCommandsTopic;

        public OrderResponse createOrder(CreateOrderRequest request) {
                return createOrder(request, "guest", null);
        }

        /**
         * Step 1 of the Saga + Transactional Outbox + API Idempotency-Key support:
         * - If Idempotency-Key was already seen, returns the existing order without
         * creating a duplicate.
         * - Otherwise saves OrderEntity + OrderItemEntity + OutboxEventEntity in ONE
         * MySQL transaction.
         */
        @Transactional(rollbackFor = Exception.class)
        public OrderResponse createOrder(CreateOrderRequest request, String userId, String idempotencyKey) {
                if (idempotencyKey != null && !idempotencyKey.isBlank()) {
                        Optional<OrderEntity> existing = orderRepository.findByIdempotencyKey(idempotencyKey.trim());
                        if (existing.isPresent()) {
                                log.info("API Idempotency-Key hit ({}) -> returning existing orderId={}",
                                                idempotencyKey, existing.get().getOrderId());
                                return OrderResponse.from(
                                                existing.get(),
                                                "Idempotent replay: returned existing order without creating a duplicate.");
                        }
                }

                String resolvedUserId = (userId == null || userId.isBlank()) ? "guest" : userId;
                String orderId = "ORD-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
                String eventId = "EVT-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
                Instant now = Instant.now();

                String productId = request.productId().trim().toUpperCase();

                BigDecimal unitPrice = request.unitPrice() != null
                                ? request.unitPrice()
                                : DEFAULT_PRICES.getOrDefault(productId, new BigDecimal("100.00"));
                BigDecimal totalAmount = unitPrice.multiply(BigDecimal.valueOf(request.quantity()));

                OrderEntity order = OrderEntity.builder()
                                .orderId(orderId)
                                .userId(resolvedUserId)
                                .idempotencyKey(idempotencyKey != null && !idempotencyKey.isBlank()
                                                ? idempotencyKey.trim()
                                                : null)
                                .eventId(eventId)
                                .productId(productId)
                                .quantity(request.quantity())
                                .amount(totalAmount)
                                .status("PAYMENT_PENDING")
                                .publishStatus("PENDING")
                                .createdAt(now)
                                .build();

                order.addItem(OrderItemEntity.builder()
                                .productId(productId)
                                .quantity(request.quantity())
                                .unitPrice(unitPrice)
                                .build());

                OrderEntity savedOrder = orderRepository.save(order);

                OrderEvent orderCreatedEvent = new OrderEvent(
                                eventId,
                                orderId,
                                resolvedUserId,
                                productId,
                                request.quantity(),
                                totalAmount,
                                "ORDER_CREATED",
                                null,
                                now);
                outboxService.enqueueEvent(orderEventsTopic, orderCreatedEvent);

                log.info("Saved Order (PAYMENT_PENDING) + Outbox ORDER_CREATED in single MySQL TX: orderId={}, userId={}, amount={}",
                                orderId, resolvedUserId, totalAmount);

                return OrderResponse.from(
                                savedOrder,
                                "Order + Outbox saved atomically. OutboxRelayScheduler will publish to Kafka; Saga will drive Payment -> Inventory.");
        }

        public List<OrderResponse> createBulkOrders(CreateOrderRequest request, int count, String userId) {
                int safeCount = Math.min(Math.max(count, 1), 20);
                List<OrderResponse> responses = new ArrayList<>(safeCount);
                for (int i = 0; i < safeCount; i++) {
                        responses.add(createOrder(request, userId, null));
                }
                return responses;
        }

        @Transactional(rollbackFor = Exception.class)
        public OrderResponse cancelOrder(String orderId, String reason) {
                OrderEntity order = orderRepository.findByOrderId(orderId)
                                .orElseThrow(() -> new NoSuchElementException("Order not found: " + orderId));
                if ("CANCELLED".equals(order.getStatus())) {
                        return OrderResponse.from(order, "Order is already CANCELLED.");
                }
                String previousStatus = order.getStatus();
                String resolvedReason = (reason == null || reason.isBlank()) ? "Cancelled by customer" : reason;
                order.setStatus("CANCELLED");
                order.setFailureReason(resolvedReason);
                OrderEntity saved = orderRepository.save(order);

                outboxService.enqueueEvent(orderEventsTopic, new OrderEvent(
                                "EVT-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase(),
                                saved.getOrderId(),
                                saved.getUserId(),
                                saved.getProductId(),
                                saved.getQuantity(),
                                saved.getAmount(),
                                "ORDER_CANCELLED",
                                resolvedReason,
                                Instant.now()));

                // Symmetric Saga compensation: if stock may already have been reserved, ask
                // Inventory to release it!
                if ("CONFIRMED".equals(previousStatus) || "INVENTORY_PENDING".equals(previousStatus)) {
                        outboxService.enqueueEvent(inventoryCommandsTopic, new OrderEvent(
                                        "EVT-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase(),
                                        saved.getOrderId(),
                                        saved.getUserId(),
                                        saved.getProductId(),
                                        saved.getQuantity(),
                                        saved.getAmount(),
                                        "RELEASE_STOCK",
                                        resolvedReason,
                                        Instant.now()));
                }

                return OrderResponse.from(saved,
                                "Order cancelled; ORDER_CANCELLED + RELEASE_STOCK queued via Outbox for refund & stock release.");
        }

        @Transactional(rollbackFor = Exception.class)
        public OrderResponse republishSameEvent(String orderId) {
                OrderEntity existing = orderRepository.findByOrderId(orderId)
                                .orElseThrow(() -> new NoSuchElementException("Order not found: " + orderId));

                OrderEvent duplicateEvent = new OrderEvent(
                                existing.getEventId(),
                                existing.getOrderId(),
                                existing.getUserId(),
                                existing.getProductId(),
                                existing.getQuantity(),
                                existing.getAmount(),
                                "RESERVE_STOCK",
                                null,
                                existing.getCreatedAt());
                outboxService.enqueueEvent(inventoryCommandsTopic, duplicateEvent);

                return OrderResponse.from(
                                existing,
                                "Duplicate RESERVE_STOCK eventId=" + existing.getEventId()
                                                + " queued for inventory-commands! Check inventory_db: stock must NOT be deducted twice.");
        }

        public void sendRawInventoryCommand(String key, String rawPayload) throws Exception {
                kafkaTemplate.send(inventoryCommandsTopic, key, rawPayload).get();
        }

        public List<OrderResponse> getAllOrders() {
                return orderRepository.findAll().stream()
                                .map(order -> OrderResponse.from(order, null))
                                .toList();
        }

        public Page<OrderResponse> getCustomerOrdersPaged(String userId, Pageable pageable) {
                Page<OrderEntity> page = (userId == null || userId.isBlank() || "all".equalsIgnoreCase(userId))
                                ? orderRepository.findAll(pageable)
                                : orderRepository.findByUserId(userId, pageable);
                return page.map(order -> OrderResponse.from(order, null));
        }

        public OrderResponse getOrderById(String orderId) {
                OrderEntity entity = orderRepository.findByOrderId(orderId)
                                .orElseThrow(() -> new NoSuchElementException("Order not found: " + orderId));
                return OrderResponse.from(entity, null);
        }

        public List<OutboxEventEntity> getOutboxEvents() {
                return outboxService.findAllOutboxEvents();
        }

        @Transactional(readOnly = true)
        public Page<OrderResponse> searchOrdersByStatus(String status, Pageable pageable) {
                if (status == null || status.isBlank()) {
                        throw new IllegalArgumentException("status must not be blank");
                }
                String normalized = status.trim().toUpperCase();
                if (!ALLOWED_STATUSES.contains(normalized)) {
                        throw new IllegalArgumentException("Unsupported order status: " + status);
                }
                int boundedSize = Math.min(Math.max(pageable.getPageSize(), 1), 50);
                Pageable bounded = PageRequest.of(
                                pageable.getPageNumber(),
                                boundedSize,
                                pageable.getSort());
                return orderRepository.findByStatus(normalized, bounded)
                                .map(order -> OrderResponse.from(order, null));
        }

        @Transactional(readOnly = true)
        public NPlusOneComparisonResponse runNPlusOneDemo(boolean optimized) {
                String label = optimized
                                ? "JOIN FETCH (OPTIMIZED - 1 SQL query total)"
                                : "LAZY findAll() (N+1 PROBLEM - 1 + N SQL queries!)";
                return measureEntityFetch(label, () -> optimized
                                ? orderRepository.findAllWithItems()
                                : orderRepository.findAll());
        }

        @Transactional(readOnly = true)
        public NPlusOneComparisonResponse runEntityGraphDemo() {
                return measureEntityFetch(
                                "@EntityGraph (Named Order.withItems - 1 SQL query)",
                                orderRepository::findAllWithEntityGraph);
        }

        @Transactional(readOnly = true)
        public NPlusOneComparisonResponse runDtoProjectionDemo() {
                sqlQueryCounter.start();
                long startNs = System.nanoTime();
                long sqlCount;
                List<OrderSummaryProjection> rows;
                try {
                        rows = orderRepository.findOrderSummaryDtos();
                } finally {
                        sqlCount = sqlQueryCounter.stopAndGetCount();
                }
                long durationMs = (System.nanoTime() - startNs) / 1_000_000;

                int totalItems = rows.stream().mapToInt(r -> (int) r.itemCount()).sum();
                List<NPlusOneComparisonResponse.OrderSummary> summaries = rows.stream()
                                .map(r -> new NPlusOneComparisonResponse.OrderSummary(
                                                r.orderId(), r.status(), r.amount(), (int) r.itemCount()))
                                .toList();

                String label = "DTO Projection (1 SQL query, zero Entity proxies in RAM!)";
                log.info("{} -> orders={}, sqlQueriesExecuted={}, durationMs={}",
                                label, summaries.size(), sqlCount, durationMs);
                return new NPlusOneComparisonResponse(label, summaries.size(), totalItems, sqlCount, durationMs,
                                summaries);
        }

        @Transactional(readOnly = true)
        public NPlusOneComparisonResponse runPagedTwoStepDemo(Pageable pageable) {
                return measureEntityFetch(
                                "2-Step Paginated Fetch (IDs LIMIT + JOIN FETCH IN -> zero in-memory OOM)",
                                () -> {
                                        Page<Long> idPage = orderRepository.findOrderIdsPage(pageable);
                                        return idPage.isEmpty()
                                                        ? List.of()
                                                        : orderRepository.findByIdInWithItems(idPage.getContent());
                                });
        }

        private NPlusOneComparisonResponse measureEntityFetch(
                        String label,
                        java.util.function.Supplier<List<OrderEntity>> fetcher) {
                sqlQueryCounter.start();
                long startNs = System.nanoTime();
                long sqlCount;
                List<OrderEntity> orders;
                int totalItems = 0;
                List<NPlusOneComparisonResponse.OrderSummary> summaries = new ArrayList<>();
                try {
                        orders = fetcher.get();
                        for (OrderEntity order : orders) {
                                int itemCount = order.getItems().size();
                                totalItems += itemCount;
                                summaries.add(new NPlusOneComparisonResponse.OrderSummary(
                                                order.getOrderId(), order.getStatus(), order.getAmount(), itemCount));
                        }
                } finally {
                        sqlCount = sqlQueryCounter.stopAndGetCount();
                }
                long durationMs = (System.nanoTime() - startNs) / 1_000_000;

                log.info("{} -> orders={}, sqlQueriesExecuted={}, durationMs={}",
                                label, orders.size(), sqlCount, durationMs);

                return new NPlusOneComparisonResponse(
                                label,
                                orders.size(),
                                totalItems,
                                sqlCount,
                                durationMs,
                                summaries);
        }
}
