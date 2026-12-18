package com.ecommerce.payment.consumer;

import com.ecommerce.payment.event.OrderEvent;
import com.ecommerce.payment.service.PaymentService;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class PaymentOrderConsumer {

    private final PaymentService paymentService;
    private final ObjectMapper objectMapper;

    @KafkaListener(topics = "${app.kafka.topic.order-events}", groupId = "${spring.kafka.consumer.group-id}")
    public void onOrderEvent(
            String rawJson,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment ack) throws Exception {

        OrderEvent event = objectMapper.readValue(rawJson, OrderEvent.class);
        log.info("[payment-group] Received eventType={}, orderId={}, partition={}, offset={}",
                event.eventType(), event.orderId(), partition, offset);

        if ("ORDER_CREATED".equals(event.eventType())) {
            paymentService.processOrderCreated(event);
        } else if ("ORDER_CANCELLED".equals(event.eventType())) {
            paymentService.compensateOrderCancelled(event);
        }

        ack.acknowledge();
    }
}
