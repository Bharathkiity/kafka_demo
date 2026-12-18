package com.ecommerce.payment.controller;

import com.ecommerce.payment.entity.PaymentEntity;
import com.ecommerce.payment.service.PaymentGatewayClient;
import com.ecommerce.payment.service.PaymentService;
import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadRegistry;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

@RestController
@RequestMapping({"/api/v1/payments", "/api/payments"})
@RequiredArgsConstructor
public class PaymentController {

    private final PaymentService paymentService;
    private final PaymentGatewayClient gatewayClient;
    private final CircuitBreakerRegistry circuitBreakerRegistry;
    private final BulkheadRegistry bulkheadRegistry;

    @GetMapping
    public ResponseEntity<List<PaymentEntity>> getAllPayments() {
        return ResponseEntity.ok(paymentService.getAllPayments());
    }

    @GetMapping("/{paymentId}")
    public ResponseEntity<?> getByPaymentId(@PathVariable String paymentId) {
        try {
            return ResponseEntity.ok(paymentService.getByPaymentId(paymentId));
        } catch (NoSuchElementException ex) {
            return ResponseEntity.status(404).body(Map.of("error", ex.getMessage()));
        }
    }

    @PostMapping("/{paymentId}/refund")
    public ResponseEntity<?> refundPayment(
            @PathVariable String paymentId,
            @RequestParam(required = false) String reason) {
        try {
            return ResponseEntity.ok(paymentService.refundByPaymentId(paymentId, reason));
        } catch (NoSuchElementException ex) {
            return ResponseEntity.status(404).body(Map.of("error", ex.getMessage()));
        } catch (IllegalStateException ex) {
            return ResponseEntity.status(409).body(Map.of("error", ex.getMessage()));
        } catch (Exception ex) {
            return ResponseEntity.internalServerError().body(Map.of("error", ex.getMessage()));
        }
    }

    @GetMapping("/order/{orderId}")
    public ResponseEntity<?> getByOrderId(@PathVariable String orderId) {
        try {
            return ResponseEntity.ok(paymentService.getByOrderId(orderId));
        } catch (NoSuchElementException ex) {
            return ResponseEntity.status(404).body(Map.of("error", ex.getMessage()));
        }
    }

    /**
     * Toggle simulated Payment Gateway health so developers can trip Resilience4j Circuit Breaker
     * from CLOSED -> OPEN -> HALF_OPEN -> CLOSED in Postman!
     */
    @PostMapping("/gateway-mode")
    public ResponseEntity<Map<String, Object>> setGatewayHealth(@RequestParam boolean healthy) {
        gatewayClient.setGatewayHealthy(healthy);
        if (healthy) {
            circuitBreakerRegistry.circuitBreaker("paymentGateway").reset();
        }
        CircuitBreaker cb = circuitBreakerRegistry.circuitBreaker("paymentGateway");
        return ResponseEntity.ok(Map.of(
                "gatewayHealthy", gatewayClient.isGatewayHealthy(),
                "circuitBreakerState", cb.getState().name()
        ));
    }

    @GetMapping("/circuit-breaker")
    public ResponseEntity<Map<String, Object>> getCircuitBreakerStatus() {
        CircuitBreaker cb = circuitBreakerRegistry.circuitBreaker("paymentGateway");
        Bulkhead bulkhead = bulkheadRegistry.bulkhead("paymentGateway");
        var metrics = cb.getMetrics();
        return ResponseEntity.ok(Map.of(
                "name", cb.getName(),
                "state", cb.getState().name(),
                "gatewayHealthy", gatewayClient.isGatewayHealthy(),
                "failureRatePercent", metrics.getFailureRate(),
                "numberOfFailedCalls", metrics.getNumberOfFailedCalls(),
                "numberOfSuccessfulCalls", metrics.getNumberOfSuccessfulCalls(),
                "numberOfNotPermittedCalls", metrics.getNumberOfNotPermittedCalls(),
                "bulkheadAvailableConcurrentCalls", bulkhead.getMetrics().getAvailableConcurrentCalls(),
                "bulkheadMaxAllowedConcurrentCalls", bulkhead.getMetrics().getMaxAllowedConcurrentCalls()
        ));
    }
}
