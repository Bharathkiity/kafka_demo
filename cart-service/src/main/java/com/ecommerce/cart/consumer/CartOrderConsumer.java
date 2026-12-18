package com.ecommerce.cart.consumer;

import com.ecommerce.cart.event.OrderEvent;
import com.ecommerce.cart.service.CartService;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Listens to order-events (consumer group: cart-group) and automatically clears
 * a customer's shopping cart once their order reaches ORDER_CONFIRMED.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class CartOrderConsumer {

    private final CartService cartService;
    private final ObjectMapper objectMapper;

    @KafkaListener(topics = "${app.kafka.topic.order-events}", groupId = "${spring.kafka.consumer.group-id}")
    public void onOrderEvent(String rawJson, Acknowledgment ack) throws Exception {
        OrderEvent event = objectMapper.readValue(rawJson, OrderEvent.class);
        if ("ORDER_CONFIRMED".equals(event.eventType()) && event.userId() != null && !event.userId().isBlank()) {
            log.info("[cart-group] Order CONFIRMED (orderId={}) -> clearing cart for userId={}",
                    event.orderId(), event.userId());
            cartService.clearCart(event.userId());
        }
        ack.acknowledge();
    }
}
