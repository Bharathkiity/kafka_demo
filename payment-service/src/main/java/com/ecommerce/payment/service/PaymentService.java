package com.ecommerce.payment.service;

import com.ecommerce.payment.entity.PaymentEntity;
import com.ecommerce.payment.event.OrderEvent;
import com.ecommerce.payment.event.PaymentEvent;
import com.ecommerce.payment.repository.PaymentRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class PaymentService {

    private final PaymentRepository paymentRepository;
    private final PaymentGatewayClient gatewayClient;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final TransactionTemplate transactionTemplate;

    @Value("${app.kafka.topic.payment-events}")
    private String paymentEventsTopic;

    /**
     * Step 2 of Saga: Charge customer idempotently when ORDER_CREATED arrives.
     * Commits DB state via TransactionTemplate BEFORE publishing to Kafka so downstream
     * readers immediately observe committed DB state when the event arrives.
     */
    public void processOrderCreated(OrderEvent orderEvent) throws Exception {
        if (paymentRepository.findByOrderId(orderEvent.orderId()).isPresent()) {
            log.warn("DUPLICATE PAYMENT SKIPPED (idempotency hit): orderId={}", orderEvent.orderId());
            return;
        }

        PaymentGatewayClient.GatewayResult result = gatewayClient.charge(
                orderEvent.orderId(), orderEvent.productId(), orderEvent.amount());

        String paymentId = "PAY-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
        String status = result.success() ? "COMPLETED" : "FAILED";
        String failureReason = result.success() ? null : result.message();

        PaymentEntity saved;
        try {
            saved = transactionTemplate.execute(tx -> {
                if (paymentRepository.findByOrderId(orderEvent.orderId()).isPresent()) {
                    return null;
                }
                return paymentRepository.save(PaymentEntity.builder()
                        .paymentId(paymentId)
                        .orderId(orderEvent.orderId())
                        .eventId(orderEvent.eventId())
                        .productId(orderEvent.productId())
                        .amount(orderEvent.amount())
                        .status(status)
                        .failureReason(failureReason)
                        .createdAt(Instant.now())
                        .build());
            });
        } catch (DataIntegrityViolationException ex) {
            log.warn("CONCURRENT DUPLICATE PAYMENT SKIPPED via DB unique constraint: orderId={}",
                    orderEvent.orderId());
            return;
        }

        if (saved == null) {
            return;
        }

        String paymentEventStatus = result.success() ? "PAYMENT_COMPLETED" : "PAYMENT_FAILED";
        publishPaymentEvent(new PaymentEvent(
                "EVT-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase(),
                saved.getOrderId(),
                saved.getPaymentId(),
                orderEvent.productId(),
                orderEvent.quantity(),
                saved.getAmount(),
                paymentEventStatus,
                failureReason,
                Instant.now()
        ));
    }

    /**
     * Saga Compensation: Called when ORDER_CANCELLED arrives (e.g., Inventory failed due to insufficient stock).
     * Automatically refunds the previously COMPLETED payment, commits DB first, then emits PAYMENT_REFUNDED.
     */
    public void compensateOrderCancelled(OrderEvent orderEvent) throws Exception {
        PaymentEntity refunded = transactionTemplate.execute(tx -> {
            PaymentEntity payment = paymentRepository.findByOrderId(orderEvent.orderId()).orElse(null);
            if (payment == null) {
                log.info("No payment found to refund for orderId={}", orderEvent.orderId());
                return null;
            }
            if (!"COMPLETED".equals(payment.getStatus())) {
                log.info("Payment for orderId={} is in status={}; no refund needed",
                        orderEvent.orderId(), payment.getStatus());
                return null;
            }

            payment.setStatus("REFUNDED");
            payment.setFailureReason("Compensated: " + orderEvent.reason());
            payment.setRefundedAt(Instant.now());
            return paymentRepository.save(payment);
        });

        if (refunded == null) {
            return;
        }

        log.warn("SAGA COMPENSATION REFUND ISSUED -> paymentId={}, orderId={}, amount={}, reason={}",
                refunded.getPaymentId(), refunded.getOrderId(), refunded.getAmount(), orderEvent.reason());

        publishPaymentEvent(new PaymentEvent(
                "EVT-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase(),
                refunded.getOrderId(),
                refunded.getPaymentId(),
                refunded.getProductId(),
                orderEvent.quantity(),
                refunded.getAmount(),
                "PAYMENT_REFUNDED",
                orderEvent.reason(),
                Instant.now()
        ));
    }

    private void publishPaymentEvent(PaymentEvent event) throws Exception {
        String json = objectMapper.writeValueAsString(event);
        kafkaTemplate.send(paymentEventsTopic, event.orderId(), json).get();
        log.info("Published PaymentEvent -> status={}, orderId={}, paymentId={}",
                event.status(), event.orderId(), event.paymentId());
    }

    public List<PaymentEntity> getAllPayments() {
        return paymentRepository.findAll();
    }

    public PaymentEntity getByOrderId(String orderId) {
        return paymentRepository.findByOrderId(orderId)
                .orElseThrow(() -> new NoSuchElementException("Payment not found for orderId: " + orderId));
    }

    public PaymentEntity getByPaymentId(String paymentId) {
        return paymentRepository.findByPaymentId(paymentId)
                .orElseThrow(() -> new NoSuchElementException("Payment not found for paymentId: " + paymentId));
    }

    /**
     * Manual or API-driven refund for a completed payment.
     * Commits DB status = REFUNDED before publishing PAYMENT_REFUNDED to Kafka.
     */
    public PaymentEntity refundByPaymentId(String paymentId, String reason) throws Exception {
        String resolvedReason = (reason != null && !reason.isBlank()) ? reason : "Manual refund requested";
        boolean[] newlyRefunded = {false};

        PaymentEntity updated = transactionTemplate.execute(tx -> {
            PaymentEntity payment = paymentRepository.findByPaymentId(paymentId)
                    .orElseThrow(() -> new NoSuchElementException("Payment not found for paymentId: " + paymentId));
            if ("REFUNDED".equals(payment.getStatus())) {
                return payment;
            }
            if (!"COMPLETED".equals(payment.getStatus())) {
                throw new IllegalStateException("Cannot refund payment in status: " + payment.getStatus());
            }
            payment.setStatus("REFUNDED");
            payment.setFailureReason(resolvedReason);
            payment.setRefundedAt(Instant.now());
            newlyRefunded[0] = true;
            return paymentRepository.save(payment);
        });

        if (newlyRefunded[0] && updated != null) {
            log.warn("MANUAL REFUND ISSUED -> paymentId={}, orderId={}, amount={}, reason={}",
                    updated.getPaymentId(), updated.getOrderId(), updated.getAmount(), resolvedReason);
            publishPaymentEvent(new PaymentEvent(
                    "EVT-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase(),
                    updated.getOrderId(),
                    updated.getPaymentId(),
                    updated.getProductId(),
                    0,
                    updated.getAmount(),
                    "PAYMENT_REFUNDED",
                    resolvedReason,
                    Instant.now()
            ));
        }
        return updated;
    }
}
