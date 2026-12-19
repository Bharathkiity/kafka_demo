package com.ecommerce.order.controller;

import com.ecommerce.order.dto.CreateOrderRequest;
import com.ecommerce.order.dto.NPlusOneComparisonResponse;
import com.ecommerce.order.dto.OrderResponse;
import com.ecommerce.order.entity.OutboxEventEntity;
import com.ecommerce.order.service.OrderService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.web.PageableDefault;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping({"/api/v1/orders", "/api/orders"})
@RequiredArgsConstructor
public class OrderController {

    private final OrderService orderService;

    @PostMapping
    public ResponseEntity<OrderResponse> createOrder(
            @Valid @RequestBody CreateOrderRequest request,
            @RequestHeader(value = "X-User-Id", defaultValue = "guest") String userId,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey) {
        OrderResponse response = orderService.createOrder(request, userId, idempotencyKey);
        boolean wasReplay = response.note() != null && response.note().startsWith("Idempotent replay:");
        return wasReplay ? ResponseEntity.ok(response) : ResponseEntity.accepted().body(response);
    }

    @PostMapping("/bulk")
    public ResponseEntity<List<OrderResponse>> createBulkOrders(
            @Valid @RequestBody CreateOrderRequest request,
            @RequestParam(defaultValue = "6") int count,
            @RequestHeader(value = "X-User-Id", defaultValue = "guest") String userId) {
        return ResponseEntity.accepted().body(orderService.createBulkOrders(request, count, userId));
    }

    @PostMapping("/{orderId}/cancel")
    public ResponseEntity<OrderResponse> cancelOrder(
            @PathVariable String orderId,
            @RequestParam(required = false) String reason) {
        return ResponseEntity.ok(orderService.cancelOrder(orderId, reason));
    }

    @PostMapping("/{orderId}/republish")
    public ResponseEntity<OrderResponse> republishOrder(@PathVariable String orderId) {
        return ResponseEntity.accepted().body(orderService.republishSameEvent(orderId));
    }

    @PostMapping("/demo-poison-pill")
    public ResponseEntity<Map<String, String>> sendPoisonPill() throws Exception {
        orderService.sendRawInventoryCommand("POISON-KEY-1", "{corrupted-json-payload");
        return ResponseEntity.accepted().body(Map.of(
                "message", "Sent malformed JSON poison pill to inventory-commands; inspect inventory-commands-dlt & /api/v1/inventory/failed-events"
        ));
    }

    @GetMapping
    public ResponseEntity<List<OrderResponse>> getAllOrders() {
        return ResponseEntity.ok(orderService.getAllOrders());
    }

    @GetMapping("/paged")
    public ResponseEntity<Page<OrderResponse>> getOrdersPaged(
            @RequestHeader(value = "X-User-Id", defaultValue = "all") String userId,
            @PageableDefault(size = 10, sort = "createdAt", direction = Sort.Direction.DESC) Pageable pageable) {
        return ResponseEntity.ok(orderService.getCustomerOrdersPaged(userId, pageable));
    }

    @GetMapping("/search")
    public ResponseEntity<Page<OrderResponse>> searchOrders(
            @RequestParam String status,
            @PageableDefault(size = 10, sort = "createdAt", direction = Sort.Direction.DESC) Pageable pageable) {
        return ResponseEntity.ok(orderService.searchOrdersByStatus(status, pageable));
    }

    @GetMapping("/outbox")
    public ResponseEntity<List<OutboxEventEntity>> getOutboxEvents() {
        return ResponseEntity.ok(orderService.getOutboxEvents());
    }

    @GetMapping("/demo-n-plus-1")
    public ResponseEntity<NPlusOneComparisonResponse> demoNPlusOne() {
        return ResponseEntity.ok(orderService.runNPlusOneDemo(false));
    }

    @GetMapping("/demo-optimized")
    public ResponseEntity<NPlusOneComparisonResponse> demoOptimized() {
        return ResponseEntity.ok(orderService.runNPlusOneDemo(true));
    }

    @GetMapping("/demo-entity-graph")
    public ResponseEntity<NPlusOneComparisonResponse> demoEntityGraph() {
        return ResponseEntity.ok(orderService.runEntityGraphDemo());
    }

    @GetMapping("/demo-dto-projection")
    public ResponseEntity<NPlusOneComparisonResponse> demoDtoProjection() {
        return ResponseEntity.ok(orderService.runDtoProjectionDemo());
    }

    @GetMapping("/demo-paged-optimized")
    public ResponseEntity<NPlusOneComparisonResponse> demoPagedOptimized(
            @PageableDefault(size = 5, sort = "createdAt", direction = Sort.Direction.DESC) Pageable pageable) {
        return ResponseEntity.ok(orderService.runPagedTwoStepDemo(pageable));
    }

    @GetMapping("/{orderId}")
    public ResponseEntity<OrderResponse> getOrder(@PathVariable String orderId) {
        return ResponseEntity.ok(orderService.getOrderById(orderId));
    }

    @GetMapping("/{orderId}/status")
    public ResponseEntity<Map<String, Object>> getOrderStatus(@PathVariable String orderId) {
        OrderResponse order = orderService.getOrderById(orderId);
        return ResponseEntity.ok(Map.of(
                "orderId", order.orderId(),
                "status", order.status(),
                "publishStatus", order.publishStatus(),
                "failureReason", order.failureReason() != null ? order.failureReason() : ""
        ));
    }
}
