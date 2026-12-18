package com.ecommerce.order.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Declares all Saga topics programmatically with 3 partitions each so running
 * from IDE (without kafka-init) automatically ensures proper partition counts.
 */
@Configuration
public class KafkaTopicConfig {

    @Value("${app.kafka.topic.order-events}")
    private String orderEventsTopic;

    @Value("${app.kafka.topic.payment-events}")
    private String paymentEventsTopic;

    @Value("${app.kafka.topic.inventory-commands}")
    private String inventoryCommandsTopic;

    @Value("${app.kafka.topic.inventory-events}")
    private String inventoryEventsTopic;

    @Bean
    public NewTopic orderEventsTopic() {
        return TopicBuilder.name(orderEventsTopic).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic paymentEventsTopic() {
        return TopicBuilder.name(paymentEventsTopic).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic inventoryCommandsTopic() {
        return TopicBuilder.name(inventoryCommandsTopic).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic inventoryEventsTopic() {
        return TopicBuilder.name(inventoryEventsTopic).partitions(3).replicas(1).build();
    }
}
