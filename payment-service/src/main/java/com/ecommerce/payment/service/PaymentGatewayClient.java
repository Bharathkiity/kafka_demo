package com.ecommerce.payment.service;

import io.github.resilience4j.bulkhead.annotation.Bulkhead;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Simulates calling an external Payment Provider (Stripe / Razorpay) protected by
 * Resilience4j @Retry + @CircuitBreaker.
 *
 * Why @Retry is placed on the outer aspect with fallbackMethod while @CircuitBreaker
 * has no fallback:
 * 1. Real gateway errors bubble through @CircuitBreaker (recording failure stats) to @Retry.
 * 2. After failures exceed threshold (4 calls, 50% rate), CircuitBreaker flips OPEN.
 * 3. Subsequent calls fail fast with CallNotPermittedException (ignored by @Retry) and
 *    immediately run gatewayFallback() without hanging!
 */
@Service
@Slf4j
public class PaymentGatewayClient {

    private final AtomicBoolean gatewayHealthy = new AtomicBoolean(true);

    public record GatewayResult(boolean success, String transactionRef, String message) {
    }

    public void setGatewayHealthy(boolean healthy) {
        gatewayHealthy.set(healthy);
        log.warn("Payment Gateway health toggled -> healthy={}", healthy);
    }

    public boolean isGatewayHealthy() {
        return gatewayHealthy.get();
    }

    @Retry(name = "paymentGateway", fallbackMethod = "gatewayFallback")
    @CircuitBreaker(name = "paymentGateway")
    @Bulkhead(name = "paymentGateway")
    public GatewayResult charge(String orderId, String productId, BigDecimal amount) {
        if (!gatewayHealthy.get() || "GATEWAY-FAIL".equalsIgnoreCase(productId)) {
            log.error("External Payment Gateway call failed for orderId={}, productId={}", orderId, productId);
            throw new IllegalStateException("External Payment Gateway timeout / 503 Service Unavailable");
        }

        String ref = "TXN-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
        log.info("External Payment Gateway APPROVED orderId={}, amount={}, ref={}", orderId, amount, ref);
        return new GatewayResult(true, ref, "Approved");
    }

    @SuppressWarnings("unused")
    public GatewayResult gatewayFallback(String orderId, String productId, BigDecimal amount, Throwable ex) {
        log.warn("FALLBACK executed for orderId={} -> {}", orderId, ex.getMessage());
        return new GatewayResult(false, null, "Payment fallback triggered: " + ex.getMessage());
    }
}
